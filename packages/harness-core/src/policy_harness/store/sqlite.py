from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

from ..canonical import jcs_bytes
from ..contracts.errors import LocalContractError
from ..contracts.operations import PreparedRequest, Valid
from ..kernel import Assembly
from ..model import Document
from ..ports import (
    FrozenMutation,
    OutboxFenceExamined,
    Q,
    Query,
    R,
    TerminalLedgerObserved,
    WholeBodyFence,
)
from ..runtime import IdSource
from ..s1.client import AdmissionRecord, Execution


class ConnectionView:
    def __init__(
        self, db: sqlite3.Connection, ids: IdSource, assembly: Assembly
    ) -> None:
        self.db, self.ids, self.assembly = db, ids, assembly

    def ask(self, query: Query[Q, R], arg: Q) -> R:
        return self.assembly.ask(self, query, arg)

    def fences(self, body: str) -> list[sqlite3.Row]:
        return self.rows(
            "SELECT rid,cause_type,cause FROM resource_fences WHERE body=?", (body,)
        )

    def resource_blocked(self, body: str, bindings: list[Document]) -> bool:
        return any(
            self.resource_fenced(body, binding["resource_id"]) for binding in bindings
        )

    def resource_fenced(self, body: str, rid: str) -> bool:
        return self.one(
            "SELECT 1 FROM resource_fences WHERE body=? AND (rid=? OR rid='*' OR cause_type='UNKNOWN_BODY')",
            (body, rid),
        ) is not None or self.ask(WholeBodyFence, body)

    def one(self, sql: str, args: Sequence[Any] = ()) -> sqlite3.Row | None:
        row: sqlite3.Row | None = self.db.execute(sql, args).fetchone()
        return row

    def rows(self, sql: str, args: Sequence[Any] = ()) -> list[sqlite3.Row]:
        return self.db.execute(sql, args).fetchall()


class Tx(ConnectionView):
    def __init__(
        self, db: sqlite3.Connection, ids: IdSource, assembly: Assembly
    ) -> None:
        super().__init__(db, ids, assembly)
        self.emitting: set[type[object]] = set()

    def emit(self, event: object) -> None:
        self.assembly.emit(self, event)

    def add_fence(
        self,
        body: str,
        rid: str,
        cause_type: str,
        cause: str,
        *,
        task: str | None = None,
        receipt: bytes | None = None,
    ) -> bool:
        return bool(
            self.db.execute(
                "INSERT OR IGNORE INTO resource_fences(body,rid,cause_type,cause,task,receipt) VALUES(?,?,?,?,?,?)",
                (body, rid, cause_type, cause, task, receipt),
            ).rowcount
        )

    def remove_fence(self, body: str, rid: str, cause_type: str, cause: str) -> bool:
        return bool(
            self.db.execute(
                "DELETE FROM resource_fences WHERE body=? AND rid=? AND cause_type=? AND cause=?",
                (body, rid, cause_type, cause),
            ).rowcount
        )

    def new(self, kind: str) -> str:
        self.ids.high_water = int(
            self.db.execute("SELECT coalesce(max(n),0) FROM id_allocations").fetchone()[
                0
            ]
        )
        value = self.ids.new(kind)
        self.db.execute(
            "INSERT INTO id_allocations VALUES(?,?)", (self.ids.high_water, value)
        )
        return value

    def event(self, task: str, kind: str, data: Document) -> None:
        values = (task, kind, jcs_bytes(data))
        self.db.execute("INSERT INTO trace(task,kind,payload) VALUES(?,?,?)", values)
        self.db.execute(
            "INSERT INTO task_events(task,kind,payload) VALUES(?,?,?)", values
        )

    def apply_admission(
        self, attempt: sqlite3.Row, reply: Valid[AdmissionRecord]
    ) -> None:
        value = reply.value
        if reply.op != "createExecution" or value["invocation_id"] != attempt["inv"]:
            raise ValueError("admission binding mismatch")
        self.merge_admission(
            self.current_attempt(attempt["inv"]),
            value["status"],
            value.get("execution_id"),
        )
        self.event(attempt["task"], "admission", dict(value))

    def save_body(self, inv: str, evidence: object) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO body_snapshots VALUES(?,?)",
            (inv, jcs_bytes(evidence)),
        )
        self.db.execute(
            "UPDATE attempts SET body_version=body_version+1 WHERE inv=?", (inv,)
        )

    def current_attempt(self, inv: str) -> sqlite3.Row:
        row: sqlite3.Row | None = self.db.execute(
            "SELECT * FROM attempts WHERE inv=?", (inv,)
        ).fetchone()
        if row is None:
            raise ValueError("unknown invocation")
        return row

    def merge_admission(
        self, a: sqlite3.Row, status: str, eid: str | None, *, from_lookup: bool = False
    ) -> bool:
        if status == "PENDING" and a["admission"] in ("ADMITTED", "REJECTED"):
            return False
        if a["eid"] is not None and eid != a["eid"]:
            raise ValueError("changed execution mapping")
        if a["admission"] in ("ADMITTED", "REJECTED"):
            if status != a["admission"]:
                raise ValueError("changed final admission")
            # Restart parks live attempts in RECONCILING until their lookup succeeds.
            if a["state"] != "RECONCILING" or not from_lookup:
                return False
        if status == "REJECTED":
            self.db.execute("DELETE FROM resume_checks WHERE inv=?", (a["inv"],))
        state = {
            "ADMITTED": "DISPATCHED",
            "PENDING": "RECONCILING",
            "REJECTED": "REJECTED",
        }[status]
        self.db.execute(
            "UPDATE attempts SET admission=?,state=?,eid=?,view='CURRENT',poll_at=CASE WHEN ?='REJECTED' THEN 0 ELSE poll_at END WHERE inv=?",
            (status, state, eid, status, a["inv"]),
        )
        if eid and self.one(
            "SELECT 1 FROM outbox WHERE inv=? AND frozen=1", (a["inv"],)
        ):
            self.ensure_cancel(a["inv"], eid)
        return True

    def apply_execution(self, attempt: sqlite3.Row, reply: Valid[Execution]) -> bool:
        a = self.current_attempt(attempt["inv"])
        value = reply.value
        if reply.op not in ("getExecution", "cancelExecution") or (
            value["execution_id"],
            value["invocation_id"],
        ) != (a["eid"], a["inv"]):
            raise ValueError("execution binding mismatch")
        revision = value["revision"]
        ledger = jcs_bytes({k: v for k, v in value.items() if k != "core_evidence"})
        prior = self.db.execute(
            "SELECT payload FROM execution_revisions WHERE eid=? AND revision=?",
            (a["eid"], revision),
        ).fetchone()
        conflict = bool(prior and prior[0] != ledger)
        if a["latest"] is not None and revision > a["latest"]:
            last = json.loads(
                self.db.execute(
                    "SELECT payload FROM execution_revisions WHERE eid=? AND revision=?",
                    (a["eid"], a["latest"]),
                ).fetchone()[0]
            )
            if "result" in last and last["result"] != value.get("result"):
                conflict = True
            cancel = last["cancel"]
            if cancel["state"] in ("ACCEPTED", "COMPLETED", "TOO_LATE"):
                allowed = (
                    ("ACCEPTED", "COMPLETED")
                    if cancel["state"] == "ACCEPTED"
                    else (cancel["state"],)
                )
                conflict |= value["cancel"]["state"] not in allowed or any(
                    value["cancel"].get(k) != v
                    for k, v in cancel.items()
                    if k != "state"
                )
        if conflict:
            self.db.execute(
                "UPDATE attempts SET view='QUARANTINED' WHERE inv=?", (a["inv"],)
            )
            self.event(a["task"], "ledger_conflict", {"execution_id": a["eid"]})
            return False
        self.db.execute(
            "INSERT OR IGNORE INTO execution_revisions VALUES(?,?,?)",
            (a["eid"], revision, ledger),
        )
        self.event(a["task"], "execution_read", dict(value))
        if a["latest"] is not None and revision < a["latest"]:
            return False
        # A ledger revision can carry several different S0 reads. Its version at
        # request start prevents an older response from replacing an intervening read,
        # even when that read repeated the previous evidence byte for byte.
        if revision == a["latest"] and attempt["body_version"] != a["body_version"]:
            if a["state"] == "DISPATCHED":
                # Completion order cannot qualify either overlapping live sample.
                self.db.execute(
                    "INSERT OR IGNORE INTO resume_checks VALUES(?)", (a["inv"],)
                )
                self.db.execute(
                    "UPDATE attempts SET poll_at=0 WHERE inv=?", (a["inv"],)
                )
            return False
        self.save_body(a["inv"], value["core_evidence"])
        self.db.execute(
            "UPDATE attempts SET latest=?,view='CURRENT' WHERE inv=?",
            (revision, a["inv"]),
        )
        if "result" in value:
            self.emit(
                TerminalLedgerObserved(a, value["state"], value["cancel"]["state"])
            )
            # A terminal GET resolves outstanding sends even when the POST
            # reply was lost. Preserve any richer settlement projection.
            self.db.execute(
                "UPDATE cancel_intents SET state=CASE WHEN state IN ('READY','READ') THEN 'REGISTERED' ELSE state END, "
                "receipt=coalesce(receipt,?) WHERE inv=?",
                (jcs_bytes(value), a["inv"]),
            )
        return True

    def ensure_cancel(self, inv: str, eid: str) -> None:
        if self.one("SELECT 1 FROM cancel_intents WHERE inv=?", (inv,)):
            return
        key = self.new("cancel")
        payload = jcs_bytes(
            {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": key}
        )
        self.db.execute(
            "INSERT INTO cancel_intents(inv,eid,key,payload,requested_at,state,due) VALUES(?,?,?,?,?,'READY',0)",
            (inv, eid, key, payload, self.assembly.now()),
        )

    def fence_attempts(self, task: str, revision: int | None = None) -> None:
        for (inv,) in self.rows(
            "SELECT inv FROM attempts WHERE task=? AND (? IS NULL OR rev=?) "
            "AND state!='CLOSED' AND (? IS NOT NULL OR state NOT IN ('ABSENT','REJECTED')) ORDER BY rowid",
            (task, revision, revision, revision),
        ):
            self.fence_outbox(task, inv)
            if revision is not None:
                self.withdraw_frozen(task, inv=inv)
        if revision is None:
            self.withdraw_frozen(task)

    def fence_outbox(self, task: str, inv: str) -> bool:
        """Record a new fence and its effect on any in-flight END in the same transaction."""
        changed = self.db.execute(
            "UPDATE outbox SET frozen=1 WHERE inv=? AND frozen=0", (inv,)
        )
        live = self.one(
            "SELECT eid FROM attempts WHERE inv=? AND eid IS NOT NULL "
            "AND state NOT IN ('CLOSED','VERIFY','REJECTED','ABSENT','BLOCKED')",
            (inv,),
        )
        if live:
            self.ensure_cancel(inv, live["eid"])
        self.emit(OutboxFenceExamined(task, inv, bool(changed.rowcount)))
        return bool(changed.rowcount)

    def withdraw_frozen(self, task: str, *, inv: str | None = None) -> None:
        rows = self.db.execute(
            "SELECT inv,rev,node FROM attempts JOIN outbox USING(inv) WHERE task=? AND state='FROZEN' AND eid IS NULL AND frozen=1 AND (? IS NULL OR inv=?)",
            (task, inv, inv),
        ).fetchall()
        reason = "operator cancel" if inv is None else "phase fenced"
        for iid, rev, node in rows:
            self.db.execute("UPDATE attempts SET state='BLOCKED' WHERE inv=?", (iid,))
            self.db.execute(
                "UPDATE nodes SET state=? WHERE task=? AND rev=? AND node=? AND state='WAIT'",
                ("BLOCKED" if inv is None else "REOBSERVE", task, rev, node),
            )
            self.event(
                task, "dispatch_denied", {"invocation_id": iid, "reason": reason}
            )
            self.event(
                task, "withdrawn_unsent", {"invocation_id": iid, "reason": reason}
            )


class Store(ConnectionView):
    @classmethod
    def open(
        cls,
        path: Path,
        ids: IdSource | None = None,
        *,
        assembly: Assembly | None = None,
    ) -> Store:
        if assembly is None:
            from ..harness import passive_assembly

            assembly = passive_assembly()
        return cls.connect(path, ids, assembly)

    @classmethod
    def connect(
        cls,
        path: Path,
        ids: IdSource | None,
        assembly: Assembly,
        *,
        active: bool = False,
    ) -> Store:
        db = sqlite3.connect(path, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA foreign_keys=ON")
            store = cls(db, ids or IdSource(), assembly)
            with store.transaction() as tx:
                if active:
                    assembly.check_tables(tx)
                for fragment in assembly.schema:
                    for sql in fragment.statements:
                        db.execute(sql)
                if [r[0] for r in tx.rows("SELECT version FROM schema_version")] != [1]:
                    raise ValueError("unsupported schema version")
                for migration in assembly.migrations:
                    if migration.needed(tx):
                        migration.apply(tx)
            with store.transaction() as tx:
                for hook in assembly.hooks("connection"):
                    hook.run(tx)
        except BaseException:
            db.close()
            raise
        return store

    @contextmanager
    def snapshot(self) -> Iterator[Store]:
        self.db.execute("SAVEPOINT read_snapshot")
        try:
            yield self
        finally:
            self.db.execute("RELEASE read_snapshot")

    def freeze_mutation(self, request: PreparedRequest) -> PreparedRequest:
        """Bind both identities to the first validated wire body, also for standalone callers."""
        if request.body is None or request.op not in (
            "createExecution",
            "cancelExecution",
        ):
            return request
        if self.db.in_transaction:
            raise LocalContractError(
                "commit the local transaction before sending a mutation"
            )
        doc = json.loads(request.body)
        key, inv = doc["idempotency_key"], doc.get("invocation_id")
        # Core's outboxes already own their immutable bytes, including on legacy stores.
        # A dispatched attempt therefore needs no new writer lock on its way to transport.
        sql = "SELECT payload FROM mutation_requests WHERE (op=? AND key=?) OR inv=? "
        args: tuple[str | None, ...] = (request.op, key, inv)
        if inv is not None:
            sql += "UNION ALL SELECT payload FROM outbox WHERE key=? OR inv=?"
            args += (key, inv)

        else:
            sql += "UNION ALL SELECT payload FROM cancel_intents WHERE key=?"
            args += (key,)

        def matches() -> list[sqlite3.Row]:
            rows = self.rows(sql, args)
            if inv is None:
                additional = self.ask(FrozenMutation, key)
                rows.extend(additional)
            return rows

        with self.snapshot():
            frozen = matches()
        if not frozen:
            with self.transaction() as tx:
                frozen = matches()
                if not frozen:
                    tx.db.execute(
                        "INSERT INTO mutation_requests VALUES(?,?,?,?)",
                        (request.op, key, inv, request.body),
                    )
                    return request
        for row in frozen:
            if row[0] != request.body and jcs_bytes(json.loads(row[0])) != jcs_bytes(
                doc
            ):
                raise LocalContractError("conflicting frozen mutation")
        return replace(request, body=frozen[0][0])

    @contextmanager
    def transaction(self) -> Iterator[Tx]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield Tx(self.db, self.ids, self.assembly)
            self.db.commit()
        finally:
            if self.db.in_transaction:
                self.db.rollback()

    def execution(self, a: sqlite3.Row) -> Document | None:
        row = self.one(
            "SELECT r.payload,b.payload FROM execution_revisions r, body_snapshots b "
            "WHERE r.eid=? AND r.revision=? AND b.inv=?",
            (a["eid"], a["latest"], a["inv"]),
        )
        return (
            None
            if row is None
            else {**json.loads(row[0]), "core_evidence": json.loads(row[1])}
        )

    def close(self) -> None:
        self.db.close()
