import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from ..canonical import jcs_bytes
from ..contracts.operations import Valid
from ..model import Wire
from ..runtime import IdSource
from ..s1.client import AdmissionRecord, Execution, InvocationLookup
from .schema import DDL


class Store:
    def __init__(self, path: Path, ids: IdSource) -> None:
        self.ids = ids
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(DDL)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def new(self, kind: str) -> str:
        while True:
            candidate = self.ids.new(kind)
            if self.db.execute(
                "INSERT OR IGNORE INTO id_allocations VALUES(?)", (candidate,)
            ).rowcount:
                return candidate

    def event(self, task: str, kind: str, data: Wire) -> None:
        self.db.execute(
            "INSERT INTO task_events(task,kind,data) VALUES(?,?,?)",
            (task, kind, jcs_bytes(data)),
        )

    def task(self, task_id: str) -> Wire:
        row = self.db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            raise KeyError(task_id)
        task = dict(row)
        for field in ("intent", "graph", "gap"):
            if task[field] is not None:
                task[field] = json.loads(task[field])
        return task

    def _check_mapping(self, inv: str, handle: str | None) -> None:
        row = self.db.execute(
            "SELECT execution FROM attempts WHERE inv=?", (inv,)
        ).fetchone()
        if row is None or (row[0] is not None and row[0] != handle):
            raise ValueError("conflicting invocation mapping")

    def apply_admission(self, inv: str, reply: Valid[AdmissionRecord]) -> None:
        if reply.op != "createExecution" or reply.value["invocation_id"] != inv:
            raise ValueError("uncorrelated admission")
        record = reply.value
        self._check_mapping(inv, record.get("execution_id"))
        self.db.execute(
            "INSERT INTO admission_reads(inv,operation,payload) VALUES(?,?,?)",
            (inv, reply.op, reply.raw),
        )
        self.db.execute(
            "UPDATE attempts SET state=?,execution=? WHERE inv=?",
            (record["status"], record.get("execution_id"), inv),
        )

    def apply_lookup(self, inv: str, reply: Valid[InvocationLookup]) -> None:
        doc = reply.value
        if reply.op != "lookupInvocation" or doc["invocation_id"] != inv:
            raise ValueError("uncorrelated lookup")
        self._check_mapping(inv, doc.get("execution_id"))
        self.db.execute(
            "INSERT INTO admission_reads(inv,operation,payload) VALUES(?,?,?)",
            (inv, reply.op, reply.raw),
        )
        if doc["status"] != "ABSENT":
            self.db.execute(
                "UPDATE attempts SET state=?, execution=COALESCE(execution,?) WHERE inv=?",
                (doc["status"], doc.get("execution_id"), inv),
            )

    def enqueue_cancel(self, inv: str, cause: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO cancel_intents(key,inv,cause,state) VALUES(?,?,?,'QUEUED')",
            (self.new("cancel"), inv, cause),
        )

    def apply_execution(self, inv: str, reply: Valid[Execution]) -> None:
        doc = reply.value
        if (
            reply.op not in ("getExecution", "cancelExecution")
            or doc["invocation_id"] != inv
        ):
            raise ValueError("uncorrelated execution")
        attempt = self.db.execute(
            "SELECT execution,latest FROM attempts WHERE inv=?", (inv,)
        ).fetchone()
        if attempt is None or attempt["execution"] != doc["execution_id"]:
            raise ValueError("execution handle does not match frozen mapping")
        if attempt["latest"]:
            previous = json.loads(attempt["latest"])
            if (
                previous.get("result") is not None
                and doc["revision"] >= previous["revision"]
                and doc.get("result") != previous["result"]
            ):
                raise ValueError("terminal result cannot change")
        self.db.execute(
            "INSERT INTO body_snapshots(inv,evidence) VALUES(?,?)",
            (inv, jcs_bytes(doc["core_evidence"])),
        )
        ledger = jcs_bytes({k: v for k, v in doc.items() if k != "core_evidence"})
        key = (doc["execution_id"], doc["revision"])
        self.db.execute(
            "INSERT OR IGNORE INTO execution_revisions VALUES(?,?,?)", (*key, ledger)
        )
        row = self.db.execute(
            "SELECT ledger FROM execution_revisions WHERE execution=? AND rev=?", key
        ).fetchone()
        if row[0] != ledger:
            raise ValueError("conflicting execution revision")
        self.db.execute(
            """UPDATE attempts SET latest=? WHERE inv=? AND execution=?
            AND (latest IS NULL OR json_extract(CAST(latest AS TEXT),'$.revision')<=?)""",
            (reply.raw, inv, *key),
        )
