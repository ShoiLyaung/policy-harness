from .audit import events
from .canonical import jcs_bytes, sha256_digest
from .model import Wire
from .store import Store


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

    def submit_task(self, principal: str, client_request_id: str, intent: Wire) -> str:
        digest = sha256_digest(intent)
        if not principal or not client_request_id:
            raise ValueError("principal and request ID required")
        with self.store.transaction():
            existing = self._request(principal, "submit", client_request_id, digest)
            if existing is not None:
                return existing
            task = self.store.new("task")
            self.store.db.execute(
                "INSERT INTO tasks VALUES(?,?,?,1,'PLANNING',NULL,NULL)",
                (task, principal, jcs_bytes(intent)),
            )
            self.store.db.execute(
                "INSERT INTO client_requests VALUES(?,?,?,?,?)",
                (principal, "submit", client_request_id, digest, task),
            )
            self.store.event(task, "submitted", {"revision": 1})
            return task

    def query_task(self, principal: str, task_id: str, min_revision: int = 0) -> Wire:
        task = self.store.task(task_id)
        if task["principal"] != principal:
            raise PermissionError(task_id)
        if task["revision"] < min_revision:
            raise LookupError("requested revision is not available")
        return task

    def cancel_task(self, principal: str, task_id: str, client_request_id: str) -> str:
        with self.store.transaction():
            self.query_task(principal, task_id)
            if self._request(principal, "cancel", client_request_id, task_id) is None:
                self.store.db.execute(
                    "INSERT INTO client_requests VALUES(?,?,?,?,?)",
                    (principal, "cancel", client_request_id, task_id, task_id),
                )
                self.store.db.execute(
                    "UPDATE tasks SET state='CANCEL_REGISTERED' WHERE id=? AND state NOT IN ('SUCCESS','FAILED')",
                    (task_id,),
                )
                for attempt in self.store.db.execute(
                    "SELECT inv FROM attempts WHERE task=? AND state NOT IN ('FROZEN','CLOSED','REJECTED','ABSENCE_PROVEN')",
                    (task_id,),
                ):
                    self.store.enqueue_cancel(attempt[0], client_request_id)
                self.store.event(task_id, "cancel_registered", {})
        return "REGISTERED"

    def stream_task_events(
        self, principal: str, task_id: str, cursor: int = 0
    ) -> list[Wire]:
        self.query_task(principal, task_id)
        return events(self.store, task_id, cursor)
