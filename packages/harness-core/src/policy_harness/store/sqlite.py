import json
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from functools import wraps
from pathlib import Path
from typing import Concatenate, ParamSpec, TypeVar

from ..canonical import jcs_bytes, sha256_digest
from ..contracts.errors import LocalContractError
from ..contracts.operations import PreparedRequest, Valid
from ..model import Wire
from ..runtime import IdSource
from ..s1.client import AdmissionRecord, Execution, InvocationLookup
from .schema import DDL

P = ParamSpec("P")
T = TypeVar("T")


def _write(
    method: Callable[Concatenate["Store", P], T],
) -> Callable[Concatenate["Store", P], T]:
    @wraps(method)
    def wrapped(store: "Store", /, *args: P.args, **kwargs: P.kwargs) -> T:
        if store.db.in_transaction:
            return method(store, *args, **kwargs)
        with store.transaction():
            return method(store, *args, **kwargs)

    return wrapped


class Store:
    def __init__(self, path: Path, ids: IdSource) -> None:
        self.ids = ids
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("BEGIN IMMEDIATE;\n" + DDL + "\nCOMMIT;")
        with self.transaction():
            for table in ("read_schedule", "cancel_intents"):
                if "backoff" not in {
                    row["name"]
                    for row in self.db.execute(f"PRAGMA table_info({table})")
                }:
                    self.db.execute(
                        f"ALTER TABLE {table} ADD COLUMN backoff INTEGER NOT NULL DEFAULT 0"
                    )
        self.restore_cancel_outcomes()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    @_write
    def new(self, kind: str) -> str:
        while True:
            candidate = self.ids.new(kind)
            if self.db.execute(
                "INSERT OR IGNORE INTO id_allocations VALUES(?)", (candidate,)
            ).rowcount:
                return candidate

    @_write
    def event(self, task: str, kind: str, data: Wire) -> None:
        self.db.execute(
            "INSERT INTO task_events(task,kind,data) VALUES(?,?,?)",
            (task, kind, jcs_bytes(data)),
        )

    @_write
    def next_sequence(self, producer: str, boot: str) -> int:
        # Existing databases used the event offset for sequence allocation.
        self.db.execute(
            """INSERT OR IGNORE INTO producer_sequences
            SELECT ?,?,COALESCE(MAX(offset),0) FROM task_events""",
            (producer, boot),
        )
        row = self.db.execute(
            """UPDATE producer_sequences SET sequence=sequence+1
            WHERE producer=? AND boot=? RETURNING sequence""",
            (producer, boot),
        ).fetchone()
        return int(row[0])

    @_write
    def queue_control(self, inv: str, operation: str) -> None:
        if operation == "REVOKE":
            queued = self.db.execute(
                """SELECT a.task FROM brief_controls c JOIN attempts a ON a.inv=c.inv
                         JOIN briefs b ON b.inv=c.inv WHERE c.inv=? AND c.operation='END' AND b.closed=0""",
                (inv,),
            ).fetchone()
            if queued:
                self.event(
                    queued["task"],
                    "control_superseded",
                    {
                        "invocation_id": inv,
                        "operation": "END",
                        "replacement": "REVOKE",
                        "reason": "interrupt_before_delivery",
                    },
                )
        self.db.execute(
            """INSERT INTO brief_controls VALUES(?,?) ON CONFLICT(inv) DO UPDATE
            SET operation='REVOKE' WHERE excluded.operation='REVOKE'""",
            (inv, operation),
        )

    def _settled_cancel_state(self, task: str, revision: int) -> tuple[str, list[str]]:
        outcomes = sorted(
            r[0]
            for r in self.db.execute(
                """SELECT DISTINCT c.state FROM cancel_intents c
                    JOIN attempts a ON a.inv=c.inv WHERE a.task=? AND a.rev=?""",
                (task, revision),
            )
        )
        if "NOT_APPLIED" in outcomes:
            return (
                "CANCEL_PARTIALLY_APPLIED"
                if "DONE" in outcomes
                else "CANCEL_NOT_APPLIED"
            ), outcomes
        return "CANCEL_SETTLED", outcomes

    def complete_ready_cancel(self, task_id: str | None = None) -> bool:
        eligible = """SELECT t.id,t.revision FROM tasks t WHERE t.state='CANCEL_REGISTERED' AND (? IS NULL OR t.id=?) AND NOT EXISTS(
                  SELECT 1 FROM attempts a JOIN briefs b ON b.inv=a.inv WHERE a.task=t.id AND
                  (a.state NOT IN ('WITHDRAWN','RECONCILED','CLOSED','REJECTED','ABSENCE_PROVEN') OR b.closed=0))
                  AND NOT EXISTS(SELECT 1 FROM attempts a JOIN cancel_intents c ON c.inv=a.inv
                                 WHERE a.task=t.id AND a.rev=t.revision AND c.state IN ('QUEUED','READ'))
                  ORDER BY t.rowid LIMIT 1"""
        scope = (task_id, task_id)
        if (
            not self.db.in_transaction
            and self.db.execute(eligible, scope).fetchone() is None
        ):
            return False
        with nullcontext() if self.db.in_transaction else self.transaction():
            row = self.db.execute(eligible, scope).fetchone()
            if row is None:
                return False
            task, revision = row
            state, outcomes = self._settled_cancel_state(task, revision)
            self.db.execute("UPDATE tasks SET state=? WHERE id=?", (state, task))
            self.event(
                task,
                "cancel_finalized",
                {"revision": revision, "state": state, "outcomes": outcomes},
            )
        return True

    @_write
    def restore_cancel_outcomes(self) -> None:
        # Recover only decisions evidenced by already-validated, persisted terminal reads.
        rows = self.db.execute("""SELECT c.key,a.task,a.rev,a.inv,a.execution,a.latest FROM cancel_intents c
             JOIN attempts a ON a.inv=c.inv WHERE c.state='DONE' AND json_type(CAST(a.latest AS TEXT),'$.result')='object'
             AND json_extract(CAST(a.latest AS TEXT),'$.cancel.state') IN ('NONE','TOO_LATE')""").fetchall()
        for r in rows:
            doc = json.loads(r["latest"])
            self.db.execute(
                "UPDATE cancel_intents SET state='NOT_APPLIED' WHERE key=?", (r["key"],)
            )
            self.event(
                r["task"],
                "cancel_not_applied",
                {
                    "invocation_id": r["inv"],
                    "execution_id": r["execution"],
                    "execution_state": doc["state"],
                    "revision": r["rev"],
                    "cancel_state": doc["cancel"]["state"],
                },
            )
        # Repair already-finalized legacy projections too, even when their
        # individual intent outcomes were correct and only aggregation was wrong.
        tasks = self.db.execute("""SELECT id,revision,state FROM tasks WHERE state IN
            ('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')""").fetchall()
        for t in tasks:
            state, outcomes = self._settled_cancel_state(t["id"], t["revision"])
            if state != t["state"]:
                self.db.execute("UPDATE tasks SET state=? WHERE id=?", (state, t["id"]))
                self.event(
                    t["id"],
                    "cancel_finalized",
                    {"revision": t["revision"], "state": state, "outcomes": outcomes},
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

    def freeze_mutation(self, request: PreparedRequest) -> PreparedRequest:
        if (
            request.op not in ("createExecution", "cancelExecution")
            or request.body is None
        ):
            return request
        doc = json.loads(request.body)
        inv = doc.get("invocation_id")
        key = doc["idempotency_key"]
        digest = sha256_digest(doc)
        with self.transaction():
            row = self.db.execute(
                "SELECT * FROM mutation_requests WHERE (operation=? AND key=?) OR inv=?",
                (request.op, key, inv),
            ).fetchone()
            if row:
                if row["digest"] != digest:
                    raise LocalContractError("conflicting frozen mutation")
                return replace(request, body=row["body"])
            # Frozen attempts in a database created before the mutation journal
            # still own both identities, even before their first send.
            if inv is not None:
                frozen = self.db.execute(
                    "SELECT invocation FROM attempts WHERE inv=? OR key=?", (inv, key)
                ).fetchone()
                if frozen and sha256_digest(json.loads(frozen[0])) != digest:
                    raise LocalContractError("conflicting frozen invocation")
            elif original := self.db.execute(
                """SELECT a.execution FROM cancel_intents c JOIN attempts a ON a.inv=c.inv
                        WHERE c.key=?""",
                (key,),
            ).fetchone():
                expected = {
                    "protocol_version": "1.0.0",
                    "execution_id": original[0],
                    "idempotency_key": key,
                }
                if doc != expected:
                    raise LocalContractError("conflicting frozen cancellation")
            self.db.execute(
                "INSERT INTO mutation_requests VALUES(?,?,?,?,?)",
                (request.op, key, inv, digest, request.body),
            )
        return request

    def _check_mapping(self, inv: str, handle: str | None) -> None:
        row = self.db.execute(
            "SELECT execution FROM attempts WHERE inv=?", (inv,)
        ).fetchone()
        if row is None or (row[0] is not None and row[0] != handle):
            raise ValueError("conflicting invocation mapping")

    @_write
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

    @_write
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

    @_write
    def schedule_read(self, inv: str, due: int, *, backoff: bool = False) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO read_schedule(inv,due,backoff) VALUES(?,?,?)",
            (inv, due, int(backoff)),
        )

    @_write
    def enqueue_cancel(self, inv: str, cause: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO cancel_intents(key,inv,cause,state) VALUES(?,?,?,'QUEUED')",
            (self.new("cancel"), inv, cause),
        )

    @_write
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
