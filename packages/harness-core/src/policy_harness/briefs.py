import json
import sqlite3
from typing import Protocol

from .canonical import brief_content_digest, jcs_bytes
from .contracts.registry import ContractRegistry
from .model import Document, stamp
from .runtime import Clock
from .store import Store
from .store.sqlite import Tx


class BriefSink(Protocol):
    def push(self, message: bytes) -> None: ...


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
        with self.store.transaction() as tx:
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

    def deliver(self, a: sqlite3.Row, operation: str = "REFRESH") -> None:
        with self.store.transaction() as tx:
            row = self.store.one("SELECT * FROM briefs WHERE inv=?", (a["inv"],))
            if row is None or row["state"] == "ENDED":
                return
            message = json.loads(row["payload"])
            now = self.clock.now()
            seq = tx.db.execute(
                "INSERT INTO brief_deliveries(inv) VALUES(?)", (a["inv"],)
            ).lastrowid
            message["producer"]["sequence"] = seq
            if a["eid"]:
                message["phase"]["execution_id"] = a["eid"]
            if operation in ("END", "REVOKE"):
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
                    command_seq=2,
                    issued_at=stamp(now),
                    reason_code="harness/phase_closed",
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
        self.sink.push(payload)

    def revoke_frozen(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.frozen FROM attempts a JOIN outbox o USING(inv) JOIN briefs b USING(inv) "
            "WHERE (o.frozen=1 OR a.state IN ('CLOSED','ABSENT','BLOCKED','REJECTED')) AND b.state='ACTIVE' ORDER BY a.rowid LIMIT 1"
        )
        if a:
            self.deliver(
                a, "REVOKE" if a["frozen"] or a["state"] == "BLOCKED" else "END"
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
