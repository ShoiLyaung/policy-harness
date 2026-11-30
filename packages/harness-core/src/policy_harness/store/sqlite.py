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
from ..model import Document
from ..runtime import IdSource
from ..s1.client import AdmissionRecord, Execution, InvocationLookup
from .schema import DDL, rekey_records


def cancel_evidence(
    db: sqlite3.Connection, task: str, rev: int
) -> tuple[bytes, ...] | None:
    """Return the terminal ledger records to join to S0 once all local obligations are settled."""
    records = []
    for a in db.execute(
        "SELECT a.state,a.admission,a.eid,a.view,e.payload,b.state AS phase,"
        "EXISTS(SELECT 1 FROM brief_deliveries d WHERE d.inv=a.inv AND d.pending=1) AS pending,"
        "EXISTS(SELECT 1 FROM resource_fences f WHERE f.cause_type='EXECUTION' AND f.cause=a.eid) AS fenced "
        "FROM attempts a LEFT JOIN briefs b USING(inv) "
        "LEFT JOIN body_snapshots s USING(inv) "
        "LEFT JOIN execution_revisions e ON (e.eid,e.revision)=(a.eid,a.latest) AND s.inv IS NOT NULL "
        "AND json_type(CAST(e.payload AS TEXT),'$.result')='object' "
        "WHERE a.task=? AND a.rev<=? ORDER BY a.inv",
        (task, rev),
    ):
        if (
            a["phase"] != "ENDED"
            or a["pending"]
            or a["fenced"]
            or a["view"] == "QUARANTINED"
        ):
            return None
        if a["eid"] is None and (
            a["state"] in ("BLOCKED", "ABSENT", "REJECTED")
            or a["admission"] == "REJECTED"
        ):
            continue
        if a["state"] != "CLOSED" or a["view"] != "CURRENT" or a["payload"] is None:
            return None
        records.append(bytes(a["payload"]))
    return tuple(records)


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
        self._admission(
            self._current_attempt(attempt["inv"]),
            value["status"],
            value.get("execution_id"),
        )
        self.event(attempt["task"], "admission", dict(value))

    def apply_lookup(
        self, attempt: sqlite3.Row, reply: Valid[InvocationLookup], proven_absence: bool
    ) -> None:
        value = reply.value
        if reply.op != "lookupInvocation" or value["invocation_id"] != attempt["inv"]:
            raise ValueError("lookup binding mismatch")
        a = self._current_attempt(attempt["inv"])
        self.event(a["task"], "lookup_read", dict(value))
        if value["status"] == "ABSENT" and a["state"] in ("ABSENT", "BLOCKED"):
            return
        if (
            (
                attempt["admission"] != a["admission"]
                or attempt["body_version"] != a["body_version"]
            )
            and a["admission"] in ("ADMITTED", "REJECTED")
            and value["status"] in ("PENDING", "ABSENT")
        ):
            return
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
            if not self._admission(
                a, value["status"], value.get("execution_id"), from_lookup=True
            ):
                return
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

        self._save_body(a["inv"], value["core_evidence"])

    def _save_body(self, inv: str, evidence: object) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO body_snapshots VALUES(?,?)",
            (inv, jcs_bytes(evidence)),
        )
        self.db.execute(
            "UPDATE attempts SET body_version=body_version+1 WHERE inv=?", (inv,)
        )

    def _current_attempt(self, inv: str) -> sqlite3.Row:
        row: sqlite3.Row | None = self.db.execute(
            "SELECT * FROM attempts WHERE inv=?", (inv,)
        ).fetchone()
        if row is None:
            raise ValueError("unknown invocation")
        return row

    def _admission(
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
            "UPDATE attempts SET admission=?,state=?,eid=?,view='CURRENT' WHERE inv=?",
            (status, state, eid, a["inv"]),
        )
        return True

    def apply_execution(self, attempt: sqlite3.Row, reply: Valid[Execution]) -> bool:
        a = self._current_attempt(attempt["inv"])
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
        self._save_body(a["inv"], value["core_evidence"])
        self.db.execute(
            "UPDATE attempts SET latest=?,view='CURRENT' WHERE inv=?",
            (revision, a["inv"]),
        )
        if "result" in value:
            self.record_terminal_cancel(a, value["state"], value["cancel"]["state"])
        return True

    def fence_outbox(self, task: str, inv: str) -> bool:
        """Record a new fence and its effect on any in-flight END in the same transaction."""
        changed = self.db.execute(
            "UPDATE outbox SET frozen=1 WHERE inv=? AND frozen=0", (inv,)
        )
        superseded = self.db.execute(
            "UPDATE briefs SET state='REVOKE_PENDING' WHERE inv=? AND state='ENDED' AND EXISTS("
            "SELECT 1 FROM brief_deliveries d WHERE d.inv=briefs.inv AND d.pending=1 "
            "AND json_extract(CAST(d.message AS TEXT),'$.operation')='END')",
            (inv,),
        )
        if superseded.rowcount:
            self.event(
                task,
                "control_superseded",
                {"invocation_id": inv, "operation": "END", "replacement": "REVOKE"},
            )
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

    def record_terminal_cancel(
        self, a: sqlite3.Row, execution_state: str, cancel: str
    ) -> None:
        if cancel in ("ACCEPTED", "COMPLETED"):
            self.db.execute(
                "UPDATE cancel_intents SET state='REGISTERED' WHERE inv=? AND state IN ('READY','READ')",
                (a["inv"],),
            )
            return
        if cancel not in ("NONE", "TOO_LATE"):
            return
        changed = self.db.execute(
            "UPDATE cancel_intents SET state='NOT_APPLIED' WHERE inv=? AND state!='NOT_APPLIED'",
            (a["inv"],),
        )
        if changed.rowcount:
            self.event(
                a["task"],
                "cancel_not_applied",
                {
                    "invocation_id": a["inv"],
                    "execution_id": a["eid"],
                    "execution_state": execution_state,
                    "revision": a["rev"],
                },
            )

    def project_cancel(
        self, task: str, rev: int, checked: tuple[bytes, ...] | None = None
    ) -> bool:
        local = cancel_evidence(self.db, task, rev)
        if local is None:
            if checked is None:
                # Older versions could publish a terminal task while settlement was in flight.
                changed = self.db.execute(
                    "UPDATE tasks SET state='CANCEL_REQUESTED' WHERE task=? AND rev=? AND state IN "
                    "('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')",
                    (task, rev),
                )
                if changed.rowcount:
                    self.event(task, "cancel_settlement_pending", {"revision": rev})
            return False
        if checked is not None and local != checked:
            return False
        outcomes = [
            r[0]
            for r in self.db.execute(
                "SELECT DISTINCT CASE c.state WHEN 'REGISTERED' THEN 'APPLIED' ELSE c.state END AS outcome "
                "FROM cancel_intents c JOIN attempts a USING(inv) WHERE a.task=? AND a.rev=? ORDER BY outcome",
                (task, rev),
            )
        ]
        if any(value not in ("APPLIED", "NOT_APPLIED") for value in outcomes):
            return False
        state = "CANCEL_SETTLED"
        if "NOT_APPLIED" in outcomes:
            state = (
                "CANCEL_PARTIALLY_APPLIED"
                if "APPLIED" in outcomes
                else "CANCEL_NOT_APPLIED"
            )
        changed = self.db.execute(
            "UPDATE tasks SET state=? WHERE task=? AND rev=? AND state!=? "
            "AND (state IN ('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED') "
            "OR (state='CANCEL_REQUESTED' AND ?))",
            (state, task, rev, state, checked is not None),
        )
        if changed.rowcount:
            self.event(
                task,
                "cancel_finalized",
                {"revision": rev, "state": state, "outcomes": outcomes},
            )
        return bool(changed.rowcount)

    def restore_outcomes(self) -> None:
        for (task,) in self.db.execute(
            "SELECT DISTINCT task FROM attempts JOIN tasks USING(task) JOIN outbox USING(inv) "
            "WHERE tasks.state='CANCEL_REQUESTED' AND attempts.state='FROZEN' AND outbox.frozen=1"
        ).fetchall():
            self.withdraw_frozen(task)
        for task, inv in self.db.execute(
            "SELECT t.task,a.inv FROM tasks t JOIN attempts a USING(task,rev) JOIN outbox o USING(inv) "
            "WHERE t.state='ACTIVE' AND a.state='FROZEN' AND a.eid IS NULL AND o.frozen=1"
        ).fetchall():
            self.withdraw_frozen(task, inv=inv)
        for a in self.db.execute(
            "SELECT a.*,e.payload FROM attempts a JOIN execution_revisions e ON (e.eid,e.revision)=(a.eid,a.latest) "
            "JOIN cancel_intents c USING(inv) WHERE a.view IN ('CURRENT','UNKNOWN') "
            "AND json_type(CAST(e.payload AS TEXT),'$.result')='object' "
            "AND (c.state IN ('READY','READ') OR (c.state='REGISTERED' AND "
            "json_extract(CAST(e.payload AS TEXT),'$.cancel.state') IN ('NONE','TOO_LATE')))"
        ).fetchall():
            record = json.loads(a["payload"])
            self.record_terminal_cancel(a, record["state"], record["cancel"]["state"])
        for task, rev in self.db.execute(
            "SELECT task,rev FROM tasks WHERE state IN ('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')"
        ).fetchall():
            self.project_cancel(task, rev)
        # Reopen only an unsupported success of the latest, absent terminal attempt.
        for task, rev, node in self.db.execute(
            "SELECT t.task,t.rev,g.terminal FROM tasks t JOIN graphs g USING(task,rev) "
            "WHERE t.state='SUCCESS' AND (SELECT state FROM attempts a WHERE (a.task,a.rev,a.node)="
            "(t.task,t.rev,g.terminal) ORDER BY number DESC LIMIT 1)='ABSENT' "
            "AND NOT EXISTS(SELECT 1 FROM verifications v WHERE v.task=t.task AND v.rev=t.rev AND v.subject=t.task "
            "AND json_extract(CAST(v.payload AS TEXT),'$.subject_ref.kind')='TASK_REVISION' "
            "AND json_extract(CAST(v.payload AS TEXT),'$.verdict')='SUCCESS')"
        ).fetchall():
            self.db.execute("UPDATE tasks SET state='ACTIVE' WHERE task=?", (task,))
            self.db.execute(
                "UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=?",
                (task, rev, node),
            )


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
            store = cls(db, ids or IdSource())
            with store.transaction() as tx:
                tx.restore_outcomes()
        except Exception:
            db.close()
            raise
        return store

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
        if inv is None:
            sql += "UNION ALL SELECT payload FROM cancel_intents WHERE key=?"
            args += (key,)
        else:
            sql += "UNION ALL SELECT payload FROM outbox WHERE key=? OR inv=?"
            args += (key, inv)
        frozen = self.rows(sql, args)
        if not frozen:
            with self.transaction() as tx:
                frozen = self.rows(sql, args)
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
