import json

from .canonical import jcs_bytes, sha256_digest
from .contracts.registry import ContractRegistry
from .model import Document, RevisionPending, TaskAccepted, validate_intent
from .store import Store


class CoreAPI:
    def __init__(
        self,
        store: Store,
        default_body: str | None = None,
        *,
        contracts: ContractRegistry | None = None,
    ) -> None:
        self.contracts = contracts or ContractRegistry.load()
        self.store = store
        self.default_body = default_body

    def submit_task(
        self,
        principal: str,
        client_request_id: str,
        intent: Document,
        *,
        body: str | None = None,
        limits: Document | None = None,
    ) -> TaskAccepted:
        body = self.default_body if body is None else body
        if not principal or not client_request_id or not body:
            raise ValueError("principal, request ID and body are required")
        digest = sha256_digest([intent, body, limits or {}])
        with self.store.transaction() as tx:
            prior = self.store.one(
                "SELECT digest,task FROM client_requests WHERE principal=? AND op='submit' AND key=?",
                (principal, client_request_id),
            )
            if prior:
                if prior["digest"] != digest:
                    raise ValueError("request ID conflict")
                return TaskAccepted(prior["task"])
            validate_intent(intent, self.contracts)
            task = tx.new("task")
            encoded = jcs_bytes(intent)
            tx.db.execute(
                "INSERT INTO tasks VALUES(?,?,1,'PLANNING',?,?,?)",
                (task, principal, encoded, body, jcs_bytes(limits or {})),
            )
            tx.db.execute("INSERT INTO goal_revisions VALUES(?,1,?)", (task, encoded))
            tx.db.execute(
                "INSERT INTO client_requests VALUES(?,'submit',?,?,?)",
                (principal, client_request_id, digest, task),
            )
            tx.event(task, "task_accepted", {"goal_revision": 1})
        return TaskAccepted(task)

    def query_task(
        self, principal: str, task_id: str, *, min_revision: int = 0
    ) -> Document | RevisionPending:
        task = task_id
        row = self.store.one(
            "SELECT * FROM tasks WHERE task=? AND principal=?", (task, principal)
        )
        if row is None:
            raise PermissionError("task unavailable")
        if row["rev"] < min_revision:
            return RevisionPending(row["rev"])
        nodes = self.store.rows(
            "SELECT node,state,gap FROM nodes WHERE task=? AND rev=? ORDER BY rowid",
            (task, row["rev"]),
        )
        return {
            "task_id": task,
            "goal_revision": row["rev"],
            "state": row["state"],
            "body": row["body"],
            "nodes": [
                {
                    "id": n["node"],
                    "state": n["state"],
                    "gap": json.loads(n["gap"]) if n["gap"] else None,
                }
                for n in nodes
            ],
            "attempts": [
                dict(a)
                for a in self.store.rows(
                    "SELECT inv,eid,rev,node,number,state,view,admission FROM attempts WHERE task=? ORDER BY rowid",
                    (task,),
                )
            ],
            "effects": [
                json.loads(v[0])
                for v in self.store.rows(
                    "SELECT payload FROM verifications WHERE task=? AND rev=? ORDER BY rowid",
                    (task, row["rev"]),
                )
            ],
            "fences": [
                dict(f)
                for f in self.store.rows(
                    "SELECT rid,cause_type,cause FROM resource_fences WHERE body=?",
                    (row["body"],),
                )
            ],
        }

    def cancel_task(self, principal: str, task_id: str, client_request_id: str) -> str:
        task = task_id
        if not principal or not client_request_id:
            raise ValueError("principal and request ID are required")
        with self.store.transaction() as tx:
            if (
                self.store.one(
                    "SELECT 1 FROM tasks WHERE task=? AND principal=?",
                    (task, principal),
                )
                is None
            ):
                raise PermissionError("task unavailable")
            prior = self.store.one(
                "SELECT task FROM client_requests WHERE principal=? AND op='cancel' AND key=?",
                (principal, client_request_id),
            )
            if prior and prior[0] != task:
                raise ValueError("request ID conflict")
            if not prior:
                tx.db.execute(
                    "INSERT INTO client_requests VALUES(?,'cancel',?,?,?)",
                    (principal, client_request_id, sha256_digest(task), task),
                )
                tx.db.execute(
                    "UPDATE tasks SET state='CANCEL_REQUESTED' WHERE task=? AND state NOT IN "
                    "('SUCCESS','FAILED','CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')",
                    (task,),
                )
                for a in self.store.rows(
                    "SELECT inv FROM attempts WHERE task=? AND state NOT IN ('CLOSED','ABSENT','REJECTED')",
                    (task,),
                ):
                    tx.fence_outbox(task, a["inv"])
                tx.withdraw_frozen(task)
                for a in tx.db.execute(
                    "SELECT inv,eid FROM attempts WHERE task=? AND eid IS NOT NULL AND state NOT IN ('CLOSED','ABSENT','REJECTED')",
                    (task,),
                ):
                    tx.ensure_cancel(a["inv"], a["eid"])
                tx.db.execute(
                    "UPDATE resync_checkpoints SET state='CANCELED' WHERE task=? AND state='OPEN'",
                    (task,),
                )
                tx.event(task, "cancel_registered", {"request": client_request_id})
        return "REGISTERED"

    def stream_task_events(
        self, principal: str, task_id: str, cursor: int | None = None
    ) -> tuple[list[Document], int]:
        task = task_id
        cursor = cursor or 0
        self.query_task(principal, task)
        rows = self.store.rows(
            "SELECT * FROM task_events WHERE task=? AND seq>? ORDER BY seq LIMIT 100",
            (task, cursor),
        )
        return (
            [
                {"id": r["seq"], "kind": r["kind"], "payload": json.loads(r["payload"])}
                for r in rows
            ],
            rows[-1]["seq"] if rows else cursor,
        )
