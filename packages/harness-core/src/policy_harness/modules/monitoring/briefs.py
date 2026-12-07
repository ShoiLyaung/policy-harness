import json
import sqlite3
from typing import Protocol

from ...canonical import brief_content_digest, jcs_bytes
from ...contracts.registry import ContractRegistry
from ...kernel import (
    Guard,
    GuardSpec,
    Migration,
    OpenHook,
    Registrar,
    SchemaFragment,
    Services,
)
from ...model import Document, stamp
from ...ports import (
    BoundCall,
    Candidate,
    ClauseDelivery,
    Permit,
    ReadView,
    Sending,
)
from ...runtime import Clock, Key, Stamp, definitely_before
from ...store import Store
from ...store.sqlite import Tx


class BriefSink(Protocol):
    def push(self, message: bytes) -> None: ...


Sink = Key[BriefSink | None]("briefs.sink")


class BriefScheduler:
    def __init__(
        self,
        store: Store,
        contracts: ContractRegistry,
        sink: BriefSink,
        clock: Clock,
        period_ns: int = 100_000_000,
        lease_ns: int = 400_000_000,
    ) -> None:
        if not 0 < period_ns < lease_ns:
            raise ValueError("refresh period must fit in lease")
        self.store, self.contracts, self.sink, self.clock = (
            store,
            contracts,
            sink,
            clock,
        )
        self.period, self.lease = period_ns, lease_ns

    def start(self, tx: Tx) -> None:
        self.boot = tx.new("writer")

    def freeze(self, tx: Tx, inv: Document, clauses: list[Document]) -> Document:
        now = self.clock.now()
        phase = {
            k: inv[k]
            for k in (
                "task_id",
                "goal_revision",
                "body_ref",
                "plan_node_id",
                "attempt",
                "invocation_id",
            )
        }
        phase.update(
            phase_id=tx.new("phase"),
            resources=[
                {"resource_id": r["resource_id"], "access": r["access"]}
                for r in inv["bindings"]
            ],
        )
        brief = {
            "protocol_version": "1.0.0",
            "brief_id": tx.new("brief"),
            "producer": {"id": "core", "boot_id": self.boot, "sequence": 1},
            "authority_generation": 1,
            "command_seq": 1,
            "phase": phase,
            "expected_protection_epoch": inv["safety"]["expected_protection_epoch"],
            "issued_at": stamp(now),
            "sent_at": stamp(now),
            "valid_from": stamp(now),
            "valid_until": stamp(now, self.lease),
            "clauses": clauses,
            "capability_ref": inv["capability_ref"],
        }
        brief["content_digest"] = brief_content_digest(brief)
        self.contracts.validate("./schemas/monitoring-brief.schema.json", brief)
        return brief

    def deliver(self, a: sqlite3.Row) -> Stamp | None:
        with self.store.transaction() as tx:
            row = self.store.one(
                "SELECT b.*,o.frozen FROM briefs b JOIN outbox o USING(inv) WHERE inv=?",
                (a["inv"],),
            )
            if row is None or row["frozen"] or row["state"] == "ENDED":
                return None
            payload = self._stage(tx, a, row)
        self.sink.push(payload)
        return Stamp(**json.loads(payload)["valid_until"])

    def _stage(self, tx: Tx, a: sqlite3.Row, row: sqlite3.Row) -> bytes:
        message = json.loads(row["payload"])
        now = self.clock.now()
        seq = tx.db.execute(
            "INSERT INTO brief_deliveries(inv) VALUES(?)", (a["inv"],)
        ).lastrowid
        assert seq is not None
        message["producer"]["sequence"] = seq
        message.update(sent_at=stamp(now), valid_until=stamp(now, self.lease))
        self.contracts.validate("./schemas/monitoring-brief.schema.json", message)
        payload = jcs_bytes(message)
        tx.db.execute(
            "UPDATE brief_deliveries SET message=? WHERE seq=?", (payload, seq)
        )
        tx.db.execute(
            "UPDATE briefs SET state='ACTIVE',due=? WHERE inv=?",
            (now.t + self.period, a["inv"]),
        )
        tx.event(a["task"], "brief_delivery", message)
        return payload


class BriefGuard(Guard):
    def __init__(self, scheduler: BriefScheduler, services: Services) -> None:
        self.scheduler, self.services = scheduler, services

    def freeze(self, tx: Tx, c: Candidate, b: BoundCall, inv: Document) -> None:
        brief = self.scheduler.freeze(tx, inv, list(b.clauses))
        tx.db.execute(
            "INSERT INTO briefs VALUES(?,?,?,?, 'FROZEN')",
            (
                inv["invocation_id"],
                brief["brief_id"],
                jcs_bytes(brief),
                inv["issued_at"]["t"],
            ),
        )

    def eligible(self, db: ReadView, a: sqlite3.Row) -> bool:
        return (
            db.one(
                "SELECT 1 FROM briefs WHERE inv=? AND (state='FROZEN' OR due<=?)",
                (a["inv"], a["selected_at"]),
            )
            is not None
        )

    def before_send(self, s: Sending) -> Permit:
        lease = self.scheduler.deliver(s.attempt)
        if not s.after_handoff:
            self.services.cut("after_brief_push")
            clock = self.services.clock
            if lease is not None and not definitely_before(clock.now(), lease, clock):
                lease = self.scheduler.deliver(s.attempt)
        return Permit(lease is not None, lease)


Timing = Key[tuple[int, int]]("briefs.timing")
Scheduler = Key[BriefScheduler]("briefs.scheduler")


def bind(services: Services, registrar: Registrar) -> None:
    sink = services.bindings.get(Sink, None)
    if sink is None:
        raise ValueError("briefs requires a sink")
    timing = services.config.options.get(Timing, (100_000_000, 400_000_000))
    scheduler = BriefScheduler(
        services.store, services.ports.contracts, sink, services.clock, *timing
    )
    services.bindings.provide(Scheduler, scheduler)
    guard = BriefGuard(scheduler, services)
    registrar.guards.extend(
        (
            GuardSpec("eligible", 20, "briefs", guard),
            GuardSpec("before_send", 20, "briefs", guard),
            GuardSpec("freeze", 20, "briefs", guard, provides=ClauseDelivery),
        )
    )
    registrar.on_open.append(
        OpenHook("driver_start", 90, scheduler.start, group="briefs.writer")
    )


def storage() -> tuple[tuple[SchemaFragment, ...], tuple[Migration, ...]]:
    schema = (
        SchemaFragment(
            "briefs",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS briefs(inv TEXT PRIMARY KEY REFERENCES attempts, id TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL, due INTEGER NOT NULL, state TEXT NOT NULL)""",
                """CREATE TABLE IF NOT EXISTS brief_deliveries(seq INTEGER PRIMARY KEY AUTOINCREMENT,
 inv TEXT REFERENCES attempts, message BLOB)""",
            ),
        ),
    )
    return schema, ()
