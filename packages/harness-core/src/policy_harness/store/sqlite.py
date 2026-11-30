from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from ..canonical import jcs_bytes
from ..contracts.operations import Valid
from ..model import Document
from ..runtime import IdSource
from ..s1.client import AdmissionRecord, Execution, InvocationLookup
from .schema import DDL, rekey_records


class Tx:
    def __init__(self, db: sqlite3.Connection, ids: IdSource) -> None:
        self.db = db
        self.ids = ids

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

    def ensure_cancel(self, inv: str, eid: str) -> None:
        if self.db.execute(
            "SELECT 1 FROM cancel_intents WHERE inv=?", (inv,)
        ).fetchone():
            return
        key = self.new("cancel")
        payload = jcs_bytes(
            {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": key}
        )
        self.db.execute(
            "INSERT INTO cancel_intents(inv,key,payload,state,due) VALUES(?,?,?,'READY',0)",
            (inv, key, payload),
        )

    def apply_admission(
        self, attempt: sqlite3.Row, reply: Valid[AdmissionRecord]
    ) -> None:
        value = reply.value
        if reply.op != "createExecution" or value["invocation_id"] != attempt["inv"]:
            raise ValueError("admission binding mismatch")
        self._admission(attempt, value["status"], value.get("execution_id"))
        self.event(attempt["task"], "admission", dict(value))

    def apply_lookup(
        self, a: sqlite3.Row, reply: Valid[InvocationLookup], proven_absence: bool
    ) -> None:
        value = reply.value
        if reply.op != "lookupInvocation" or value["invocation_id"] != a["inv"]:
            raise ValueError("lookup binding mismatch")
        self.event(a["task"], "lookup_read", dict(value))
        self.db.execute(
            "INSERT OR REPLACE INTO body_snapshots VALUES(?,?)",
            (a["inv"], jcs_bytes(value["core_evidence"])),
        )
        if (
            a["admission"] in ("ADMITTED", "REJECTED")
            and value["status"] != a["admission"]
        ):
            self.db.execute(
                "UPDATE attempts SET view='QUARANTINED' WHERE inv=?", (a["inv"],)
            )
            self.event(a["task"], "ledger_conflict", {"invocation_id": a["inv"]})
            return
        if value["status"] != "ABSENT":
            self._admission(a, value["status"], value.get("execution_id"))
            if value["status"] == "ADMITTED":
                self.db.execute(
                    "UPDATE attempts SET poll_at=0 WHERE inv=?", (a["inv"],)
                )
        elif proven_absence and a["admission"] is None:
            self.db.execute("DELETE FROM resume_checks WHERE inv=?", (a["inv"],))
            self.db.execute(
                "UPDATE attempts SET state='ABSENT',view='CURRENT' WHERE inv=?",
                (a["inv"],),
            )
            self.db.execute(
                "UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=? AND state='WAIT' "
                "AND NOT EXISTS (SELECT 1 FROM attempts WHERE task=? AND rev=? AND node=? AND number>?)",
                (
                    a["task"],
                    a["rev"],
                    a["node"],
                    a["task"],
                    a["rev"],
                    a["node"],
                    a["number"],
                ),
            )
            self.event(a["task"], "absence_proven", {"invocation_id": a["inv"]})
        else:
            self.db.execute(
                "UPDATE attempts SET state='RECONCILING',view='UNKNOWN' WHERE inv=?",
                (a["inv"],),
            )

    def _admission(self, a: sqlite3.Row, status: str, eid: str | None) -> None:
        if a["eid"] and eid != a["eid"]:
            raise ValueError("changed execution mapping")
        if status == "REJECTED":
            self.db.execute("DELETE FROM resume_checks WHERE inv=?", (a["inv"],))
        state = {
            "ADMITTED": "DISPATCHED",
            "PENDING": "RECONCILING",
            "REJECTED": "REJECTED",
        }[status]
        self.db.execute(
            "UPDATE attempts SET admission=?,state=?,eid=?,view='CURRENT' WHERE inv=?",
            (status, state, eid, a["inv"]),
        )

    def apply_execution(self, a: sqlite3.Row, reply: Valid[Execution]) -> bool:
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
        self.db.execute(
            "INSERT OR REPLACE INTO body_snapshots VALUES(?,?)",
            (a["inv"], jcs_bytes(value["core_evidence"])),
        )
        self.db.execute(
            "UPDATE attempts SET latest=?,view='CURRENT' WHERE inv=?",
            (revision, a["inv"]),
        )
        return True


class Store:
    def __init__(self, db: sqlite3.Connection, ids: IdSource) -> None:
        self.db = db
        self.ids = ids

    @classmethod
    def open(cls, path: Path, ids: IdSource | None = None) -> Store:
        db = sqlite3.connect(path, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        try:
            db.executescript(DDL)
            rekey_records(db)
        except Exception:
            db.close()
            raise
        return cls(db, ids or IdSource())

    @contextmanager
    def transaction(self) -> Iterator[Tx]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield Tx(self.db, self.ids)
            self.db.commit()
        finally:
            if self.db.in_transaction:
                self.db.rollback()

    def one(self, sql: str, args: Sequence[Any] = ()) -> sqlite3.Row | None:
        row: sqlite3.Row | None = self.db.execute(sql, args).fetchone()
        return row

    def rows(self, sql: str, args: Sequence[Any] = ()) -> list[sqlite3.Row]:
        return self.db.execute(sql, args).fetchall()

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
