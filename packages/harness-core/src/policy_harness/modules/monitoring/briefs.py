import json
import sqlite3
from typing import Protocol

from ...canonical import brief_content_digest, jcs_bytes
from ...contracts.registry import ContractRegistry
from ...kernel import (
    Guard,
    GuardSpec,
    LaneSpec,
    Migration,
    OpenHook,
    Registrar,
    SchemaFragment,
    Services,
    Turn,
    lane,
)
from ...model import Document, stamp
from ...ports import (
    BoundCall,
    Candidate,
    ClauseDelivery,
    HadNonControlDelivery,
    OutboxFenceExamined,
    Permit,
    PhaseById,
    PhaseByInvocation,
    PhaseClosed,
    Query,
    ReadView,
    Sending,
)
from ...runtime import Clock, Key, Stamp, definitely_before
from ...store import Store
from ...store.sqlite import Tx


class BriefSink(Protocol):
    def push(self, message: bytes) -> None: ...


Sink = Key[BriefSink | None]("briefs.sink")
DueControl = Query[int, bool]("due_control", lambda db, now: False)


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
        self.control_attempts = 0
        self.last_control = self.control_attempts

    def start(self, tx: Tx) -> None:
        self.boot = tx.new("writer")
        # Old stores only recorded ticks. Keep at most one period of legacy backoff.
        now = self.clock.now()
        tx.db.execute(
            "UPDATE brief_deliveries SET retry_at=0,retry_clock=NULL WHERE pending=1 "
            "AND (retry_clock!=? OR retry_at>?)",
            (now.clock_domain, now.t + self.period),
        )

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

    def deliver(self, a: sqlite3.Row, operation: str = "REFRESH") -> Stamp | None:
        with self.store.transaction() as tx:
            row = self.store.one(
                "SELECT b.*,o.frozen FROM briefs b JOIN outbox o USING(inv) WHERE inv=?",
                (a["inv"],),
            )
            if row is None or (
                operation == "REFRESH" and (row["frozen"] or row["state"] == "ENDED")
            ):
                return None
            command_seq = 2
            pending = None
            if row["state"] in ("ENDED", "REVOKE_PENDING"):
                prior = self.store.one(
                    "SELECT * FROM brief_deliveries WHERE inv=? ORDER BY seq DESC LIMIT 1",
                    (a["inv"],),
                )
                assert prior is not None
                previous = json.loads(prior["message"])
                if row["state"] == "REVOKE_PENDING":
                    operation = "REVOKE"
                if prior["pending"] and operation == previous["operation"]:
                    if prior["retry_at"] > self.clock.now().t:
                        return None
                    pending = prior
                elif prior["pending"] and operation == "REVOKE":
                    if row["state"] != "REVOKE_PENDING":
                        tx.event(
                            a["task"],
                            "control_superseded",
                            {
                                "invocation_id": a["inv"],
                                "operation": previous["operation"],
                                "replacement": operation,
                            },
                        )
                    tx.db.execute(
                        "UPDATE brief_deliveries SET pending=0 WHERE seq=?",
                        (prior["seq"],),
                    )
                    command_seq = previous["command_seq"] + 1
                else:
                    if operation != previous["operation"]:
                        tx.event(
                            a["task"],
                            "control_superseded",
                            {
                                "invocation_id": a["inv"],
                                "operation": operation,
                                "winner": previous["operation"],
                            },
                        )
                    return None
            elif operation == "END" and row["frozen"]:
                operation = "REVOKE"
            if pending is None:
                seq, payload = self._stage(tx, a, row, operation, command_seq)
            else:
                seq, payload = pending["seq"], pending["message"]
        if operation == "REFRESH":
            self.sink.push(payload)
            return Stamp.from_wire(json.loads(payload)["valid_until"])
        self.control_attempts += 1
        try:
            self.sink.push(payload)
        except OSError:
            with self.store.transaction() as tx:
                now = self.clock.now()
                tx.db.execute(
                    "UPDATE brief_deliveries SET retry_at=?,retry_clock=? WHERE seq=? AND pending=1",
                    (now.t + self.period, now.clock_domain, seq),
                )
            return None
        with self.store.transaction() as tx:
            tx.db.execute(
                "UPDATE brief_deliveries SET pending=0 WHERE seq=? AND pending=1 AND EXISTS("
                "SELECT 1 FROM briefs b WHERE b.inv=brief_deliveries.inv AND b.state='ENDED')",
                (seq,),
            )
        return None

    def _stage(
        self, tx: Tx, a: sqlite3.Row, row: sqlite3.Row, operation: str, command_seq: int
    ) -> tuple[int, bytes]:
        message = json.loads(row["payload"])
        now = self.clock.now()
        control = operation in ("END", "REVOKE")
        seq = tx.db.execute(
            "INSERT INTO brief_deliveries(inv,pending) VALUES(?,?)", (a["inv"], control)
        ).lastrowid
        assert seq is not None
        message["producer"]["sequence"] = seq
        if a["eid"]:
            message["phase"]["execution_id"] = a["eid"]
        if control:
            message = {
                k: message[k]
                for k in (
                    "protocol_version",
                    "producer",
                    "brief_id",
                    "phase",
                    "authority_generation",
                    "expected_protection_epoch",
                    "content_digest",
                )
            }
            message.update(
                operation=operation,
                message_id=tx.new("control"),
                command_seq=command_seq,
                issued_at=stamp(now),
                reason_code="x-s2/phase_closed",
            )
            schema, state = "brief-control", "ENDED"
        else:
            message.update(sent_at=stamp(now), valid_until=stamp(now, self.lease))
            schema, state = "monitoring-brief", "ACTIVE"
        self.contracts.validate(f"./schemas/{schema}.schema.json", message)
        payload = jcs_bytes(message)
        tx.db.execute(
            "UPDATE brief_deliveries SET message=? WHERE seq=?", (payload, seq)
        )
        tx.db.execute(
            "UPDATE briefs SET state=?,due=? WHERE inv=?",
            (state, now.t + self.period, a["inv"]),
        )
        tx.event(a["task"], "brief_delivery", message)
        return seq, payload

    def revoke_frozen(self, *, retries: bool = True) -> bool:
        a = self.store.one(
            "SELECT a.*,o.frozen,json_extract(CAST(d.message AS TEXT),'$.operation') AS pending_op "
            "FROM attempts a JOIN outbox o USING(inv) JOIN briefs b USING(inv) "
            "LEFT JOIN brief_deliveries d ON d.inv=a.inv AND d.pending=1 "
            "WHERE (d.seq IS NOT NULL AND ((d.retry_at<=? AND (? OR d.retry_at=0)) OR b.state='REVOKE_PENDING')) "
            "OR (o.frozen=1 AND a.state='BLOCKED' AND b.state='FROZEN') "
            "OR ((o.frozen=1 OR a.state IN ('CLOSED','ABSENT','BLOCKED','REJECTED')) AND b.state='ACTIVE') "
            "ORDER BY CASE WHEN b.state='REVOKE_PENDING' THEN 0 ELSE coalesce(d.retry_at,0) END,"
            "d.seq IS NULL,d.seq,a.rowid LIMIT 1",
            (self.clock.now().t, retries),
        )
        if a:
            self.deliver(
                a,
                a["pending_op"]
                or ("REVOKE" if a["frozen"] or a["state"] == "BLOCKED" else "END"),
            )
        return a is not None

    def tick(self) -> bool:
        row = self.store.one(
            "SELECT a.* FROM attempts a JOIN briefs b USING(inv) JOIN outbox o USING(inv) "
            "WHERE b.state='ACTIVE' AND o.frozen=0 AND a.state='DISPATCHED' AND a.view='CURRENT' AND NOT EXISTS(SELECT 1 FROM resume_checks WHERE inv=a.inv) AND b.due<=? ORDER BY b.due LIMIT 1",
            (self.clock.now().t,),
        )
        if row:
            self.deliver(row)
        return row is not None

    def after_ingress(self, turn: Turn) -> None:
        if self.last_control != self.control_attempts:
            self.last_control = self.control_attempts
            turn.tags.add("after_control")

    def rotate(self, turn: Turn) -> bool:
        return turn.has("after_control") and self.store.ask(
            DueControl, self.clock.now().t
        )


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
                int(inv["issued_at"]["t"]),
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


def supersede(tx: Tx, event: OutboxFenceExamined) -> None:
    task, inv = event.task, event.inv
    superseded = tx.db.execute(
        "UPDATE briefs SET state='REVOKE_PENDING' WHERE inv=? AND state='ENDED' AND EXISTS("
        "SELECT 1 FROM brief_deliveries d WHERE d.inv=briefs.inv AND d.pending=1 "
        "AND json_extract(CAST(d.message AS TEXT),'$.operation')='END')",
        (inv,),
    )
    if superseded.rowcount:
        tx.event(
            task,
            "control_superseded",
            {"invocation_id": inv, "operation": "END", "replacement": "REVOKE"},
        )


def upgrade(tx: Tx) -> None:
    db = tx.db
    if not db.execute(
        "SELECT 1 FROM pragma_table_info('brief_deliveries') WHERE name='pending'"
    ).fetchone():
        db.execute(
            "ALTER TABLE brief_deliveries ADD COLUMN pending INTEGER NOT NULL DEFAULT 0"
        )
        # An old control may have committed just before the process lost its push.
        db.execute(
            "UPDATE brief_deliveries SET pending=1 WHERE seq IN ("
            "SELECT max(d.seq) FROM brief_deliveries d JOIN briefs b USING(inv) "
            "WHERE b.state='ENDED' GROUP BY d.inv)"
        )
    db.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS pending_control ON brief_deliveries(inv) WHERE pending=1"
    )
    if not db.execute(
        "SELECT 1 FROM pragma_table_info('brief_deliveries') WHERE name='retry_at'"
    ).fetchone():
        db.execute(
            "ALTER TABLE brief_deliveries ADD COLUMN retry_at INTEGER NOT NULL DEFAULT 0"
        )
    if not db.execute(
        "SELECT 1 FROM pragma_table_info('brief_deliveries') WHERE name='retry_clock'"
    ).fetchone():
        db.execute("ALTER TABLE brief_deliveries ADD COLUMN retry_clock TEXT")


def phase_by_inv(db: ReadView, inv: str) -> sqlite3.Row | None:
    return db.one(
        "SELECT b.*, EXISTS(SELECT 1 FROM brief_deliveries d WHERE d.inv=b.inv AND d.pending=1) AS pending FROM briefs b WHERE inv=?",
        (inv,),
    )


def phase_closed(db: ReadView, inv: str) -> bool:
    phase = phase_by_inv(db, inv)
    return phase is not None and phase["state"] == "ENDED" and not phase["pending"]


Timing = Key[tuple[int, int]]("briefs.timing")
Scheduler = Key[BriefScheduler]("briefs.scheduler")


def bind_connection(registrar: Registrar) -> None:
    registrar.query(PhaseByInvocation, phase_by_inv)
    registrar.query(
        PhaseById,
        lambda db, uid: db.one("SELECT inv,id,payload FROM briefs WHERE id=?", (uid,)),
    )
    registrar.query(PhaseClosed, phase_closed)
    registrar.query(
        HadNonControlDelivery,
        lambda db, inv: (
            db.one(
                "SELECT 1 FROM brief_deliveries WHERE inv=? AND json_type(CAST(message AS TEXT),'$.operation') IS NULL",
                (inv,),
            )
            is not None
        ),
    )
    registrar.query(
        DueControl,
        lambda db, now: (
            db.one(
                "SELECT 1 FROM brief_deliveries WHERE pending=1 AND retry_at BETWEEN 1 AND ? LIMIT 1",
                (now,),
            )
            is not None
        ),
    )
    registrar.subscribe(OutboxFenceExamined, 20, supersede)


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
    registrar.policies.append(scheduler)
    registrar.lanes.extend(
        (
            LaneSpec(
                "monitoring.revoke",
                "pre",
                40,
                lambda turn: scheduler.revoke_frozen(
                    retries=not turn.has("after_control")
                ),
            ),
            lane("monitoring.tick", 170, scheduler.tick),
            LaneSpec(
                "monitoring.retry",
                "idle",
                300,
                lambda turn: turn.has("after_control") and scheduler.revoke_frozen(),
            ),
        )
    )

    def end(attempt: sqlite3.Row, verdict: str) -> None:
        scheduler.deliver(attempt, "END")

    registrar.verification_committed.append(end)


def storage() -> tuple[tuple[SchemaFragment, ...], tuple[Migration, ...]]:
    schema = (
        SchemaFragment(
            "briefs",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS briefs(inv TEXT PRIMARY KEY REFERENCES attempts, id TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL, due INTEGER NOT NULL, state TEXT NOT NULL)""",
                """CREATE TABLE IF NOT EXISTS brief_deliveries(seq INTEGER PRIMARY KEY AUTOINCREMENT,
 inv TEXT REFERENCES attempts, message BLOB, pending INTEGER NOT NULL DEFAULT 0,
 retry_at INTEGER NOT NULL DEFAULT 0, retry_clock TEXT)""",
            ),
        ),
    )
    migrations = (
        Migration(
            "20.briefs",
            ("briefs",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM pragma_index_list('brief_deliveries') WHERE name='pending_control'"
                )
                or len(
                    db.rows(
                        "SELECT name FROM pragma_table_info('brief_deliveries') WHERE name IN ('pending','retry_at','retry_clock')"
                    )
                )
                != 3
            ),
            upgrade,
        ),
    )
    return schema, migrations
