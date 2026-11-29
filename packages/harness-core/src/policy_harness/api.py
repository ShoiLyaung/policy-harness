import json
from dataclasses import dataclass

from .audit import events
from .canonical import jcs_bytes, sha256_digest
from .model import Wire
from .store import Store


@dataclass(frozen=True)
class TaskAccepted:
    task_id: str
    status: str = "ACCEPTED"


class CoreAPI:
    def __init__(self, store: Store) -> None:
        self.store = store

    def _request(self, principal: str, op: str, key: str, digest: str) -> str | None:
        row = self.store.db.execute(
            "SELECT digest,task FROM client_requests WHERE principal=? AND operation=? AND key=?",
            (principal, op, key),
        ).fetchone()
        if row is None:
            return None
        if row[0] != digest:
            raise ValueError("client request identity conflict")
        return str(row[1])

    def submit_task(
        self,
        principal: str,
        client_request_id: str,
        intent: Wire,
        *,
        body: Wire | None = None,
        limits: Wire | None = None,
    ) -> TaskAccepted:
        intent = dict(intent)
        if body is not None:
            intent["body_ref"] = body
        if limits is not None:
            if set(limits) - {"start_within_ms", "max_runtime_ms"} or any(
                type(v) is not int or v <= 0 for v in limits.values()
            ):
                raise ValueError("unsupported task limits")
            intent["limits"] = limits
        digest = sha256_digest(intent)
        if not principal or not client_request_id:
            raise ValueError("principal and request ID required")
        with self.store.transaction():
            existing = self._request(principal, "submit", client_request_id, digest)
            if existing is not None:
                return TaskAccepted(existing)
            task = self.store.new("task")
            self.store.db.execute(
                "INSERT INTO tasks VALUES(?,?,?,1,'PLANNING',NULL,NULL)",
                (task, principal, jcs_bytes(intent)),
            )
            self.store.db.execute(
                "INSERT INTO client_requests VALUES(?,?,?,?,?)",
                (principal, "submit", client_request_id, digest, task),
            )
            self.store.db.execute(
                "INSERT INTO goal_revisions VALUES(?,1,?)", (task, jcs_bytes(intent))
            )
            self.store.event(task, "submitted", {"revision": 1})
            return TaskAccepted(task)

    def query_task(self, principal: str, task_id: str, min_revision: int = 0) -> Wire:
        task = self.store.task(task_id)
        if task["principal"] != principal:
            raise PermissionError(task_id)
        if task["revision"] < min_revision:
            raise LookupError("requested revision is not available")
        task["nodes"] = dict(
            self.store.db.execute(
                "SELECT node,state FROM nodes WHERE task=? AND rev=?",
                (task_id, task["revision"]),
            )
        )
        task["verifications"] = [
            json.loads(r[0])
            for r in self.store.db.execute(
                "SELECT doc FROM verifications WHERE task=? AND rev=? ORDER BY rowid",
                (task_id, task["revision"]),
            )
        ]
        task["resource_fences"] = [
            dict(r)
            for r in self.store.db.execute(
                "SELECT f.* FROM resource_fences f JOIN attempts a ON a.inv=f.inv WHERE a.task=?",
                (task_id,),
            )
        ]
        return task

    def cancel_task(self, principal: str, task_id: str, client_request_id: str) -> str:
        if not principal or not client_request_id:
            raise ValueError("principal and request ID required")
        with self.store.transaction():
            self.query_task(principal, task_id)
            if self._request(principal, "cancel", client_request_id, task_id) is None:
                self.store.db.execute(
                    "INSERT INTO client_requests VALUES(?,?,?,?,?)",
                    (principal, "cancel", client_request_id, task_id, task_id),
                )
                self.store.db.execute(
                    "UPDATE tasks SET state='CANCEL_REGISTERED' WHERE id=? AND state NOT IN ('SUCCESS','FAILED','CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')",
                    (task_id,),
                )
                for row in self.store.db.execute(
                    "SELECT inv,state FROM attempts WHERE task=?", (task_id,)
                ):
                    if row["state"] == "FROZEN":
                        self.store.db.execute(
                            "UPDATE attempts SET state='WITHDRAWN' WHERE inv=?",
                            (row["inv"],),
                        )
                        self.store.queue_control(row["inv"], "REVOKE")
                    elif row["state"] in (
                        "ADMITTED",
                        "PENDING",
                        "UNKNOWN",
                        "RECOVER",
                        "CREATE_POSSIBLY_SENT",
                    ):
                        self.store.enqueue_cancel(row["inv"], client_request_id)
                    elif row["state"] in ("WITHDRAWN", "ABSENCE_PROVEN", "REJECTED"):
                        if self.store.db.execute(
                            "SELECT 1 FROM briefs WHERE inv=? AND closed=0",
                            (row["inv"],),
                        ).fetchone():
                            self.store.queue_control(row["inv"], "END")
                    elif row["state"] == "VERIFY":
                        self.store.db.execute(
                            "UPDATE attempts SET state='CANCEL_SETTLING' WHERE inv=?",
                            (row["inv"],),
                        )
                        self.store.queue_control(row["inv"], "END")
                self.store.event(task_id, "cancel_registered", {})
        return "REGISTERED"

    def stream_task_events(
        self, principal: str, task_id: str, cursor: int = 0
    ) -> list[Wire]:
        self.query_task(principal, task_id)
        return events(self.store, task_id, cursor)
