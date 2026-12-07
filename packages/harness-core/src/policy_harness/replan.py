"""Revision changes and Planner feedback share the verification transaction."""

import json
from dataclasses import asdict
from sqlite3 import Row

from .canonical import jcs_bytes
from .kernel import Replan, Services
from .model import Document, validate_intent
from .plan import Snapshot
from .ports import CandidateCapabilities, ReadView, TaskReplanned
from .store.sqlite import Tx


def used_replans(db: ReadView, task: str) -> int:
    row = db.one(
        "SELECT count(*) FROM replans WHERE task=? AND to_rev>from_rev "
        "AND json_extract(CAST(cause AS TEXT),'$.kind')!='correction'",
        (task,),
    )
    assert row is not None
    return int(row[0])


class Planning:
    def __init__(self, services: Services) -> None:
        self.services = services

    def replan(
        self,
        tx: Tx,
        task: str,
        revision: int,
        cause: Document,
        intent: Document | None = None,
    ) -> bool:
        current = tx.one(
            "SELECT state,intent FROM tasks WHERE task=? AND rev=? AND state IN ('ACTIVE','PLANNING','RESYNC')",
            (task, revision),
        )
        if current is None:
            return False
        correction = cause["kind"] == "correction"
        if current["state"] == "RESYNC" and not correction:
            return False
        if correction and intent is None:
            raise ValueError("a correction requires confirmed intent")
        if intent is not None:
            validate_intent(intent, self.services.ports.contracts)
        tx.fence_attempts(task, revision)
        exhausted = (
            not correction
            and used_replans(tx, task) >= self.services.config.max_replans
        )
        next_rev = revision if exhausted else revision + 1
        event = TaskReplanned(task, revision, next_rev, cause)
        tx.db.execute(
            "INSERT INTO replans(task,from_rev,to_rev,cause,at) VALUES(?,?,?,?,?)",
            (task, revision, next_rev, jcs_bytes(cause), self.services.clock.now().t),
        )
        if exhausted:
            tx.db.execute(
                "UPDATE tasks SET state='FAILED',reason='replan_budget_exhausted' WHERE task=?",
                (task,),
            )
        else:
            payload = current["intent"] if intent is None else jcs_bytes(intent)
            tx.db.execute(
                "UPDATE tasks SET rev=?,state='PLANNING',intent=? WHERE task=?",
                (next_rev, payload, task),
            )
            tx.db.execute(
                "INSERT INTO goal_revisions VALUES(?,?,?)", (task, next_rev, payload)
            )
        tx.emit(event)
        data = asdict(event)
        if exhausted:
            data["reason"] = "replan_budget_exhausted"
        tx.event(task, "replanned", data)
        return True

    def snapshot(self, task: str, revision: int, intent: Document) -> Snapshot:
        with self.services.store.snapshot() as db:
            row = db.one("SELECT body FROM tasks WHERE task=?", (task,))
            assert row is not None
            feedback = []
            for entry in db.rows(
                "SELECT v.rev,v.id,v.payload,coalesce(a.node,g.terminal) AS node FROM verifications v "
                "LEFT JOIN attempts a ON a.task=v.task AND a.rev=v.rev AND v.subject IN (a.inv,a.eid) "
                "JOIN graphs g ON g.task=v.task AND g.rev=v.rev WHERE v.task=? ORDER BY v.rowid DESC LIMIT ?",
                (task, self.services.config.feedback_window),
            ):
                report = json.loads(entry["payload"])
                feedback.append(
                    {
                        "revision": entry["rev"],
                        "node": entry["node"],
                        "verdict": report["verdict"],
                        "checks": report["checks"],
                        "verification_id": entry["id"],
                    }
                )
            used = used_replans(db, task)
            previous = db.one(
                "SELECT cause FROM replans WHERE task=? AND to_rev=?", (task, revision)
            )
            return Snapshot(
                task,
                revision,
                intent,
                tuple(reversed(feedback)),
                used,
                max(0, self.services.config.max_replans - used),
                db.ask(CandidateCapabilities, row["body"]),
                json.loads(previous[0]) if previous else None,
            )

    def progress(self, tx: Tx, attempt: Row, verdict: str) -> None:
        task, revision, node = attempt["task"], attempt["rev"], attempt["node"]
        if (
            verdict == "UNKNOWN"
            and attempt["reverifies"] < self.services.config.unknown_reverifies
        ):
            tx.db.execute(
                "UPDATE attempts SET reverifies=reverifies+1,poll_at=? WHERE inv=?",
                (
                    self.services.clock.now().t + self.services.config.poll_ns,
                    attempt["inv"],
                ),
            )
            return
        if verdict == "UNKNOWN":
            tx.db.execute(
                "UPDATE attempts SET state='CLOSED' WHERE inv=?", (attempt["inv"],)
            )
        tx.db.execute(
            "UPDATE nodes SET state=? WHERE task=? AND rev=? AND node=?",
            (verdict, task, revision, node),
        )
        if verdict == "SUCCESS":
            if node == attempt["terminal"]:
                tx.db.execute(
                    "UPDATE tasks SET state='SUCCESS' WHERE task=? AND rev=? AND state='ACTIVE'",
                    (task, revision),
                )
        else:
            self.services.bindings.require(Replan)(
                tx,
                task,
                revision,
                {
                    "kind": "unknown_exhausted"
                    if verdict == "UNKNOWN"
                    else "node_failed",
                    "node": node,
                },
            )
