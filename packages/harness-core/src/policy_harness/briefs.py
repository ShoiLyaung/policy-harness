import json
import sqlite3
from typing import Protocol

from .canonical import brief_content_digest, jcs_bytes
from .contracts.registry import ContractRegistry
from .model import Document, stamp
from .runtime import Clock, Stamp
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
        self.control_attempts = 0
        with self.store.transaction() as tx:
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
            return Stamp(**json.loads(payload)["valid_until"])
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
