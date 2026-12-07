"""Durable, idempotent stop requests for fenced executions."""

import json
from typing import Literal

from .canonical import jcs_bytes
from .contracts.operations import Correlation, Valid
from .kernel import Services


class Cancellation:
    def __init__(self, services: Services) -> None:
        self.services = services
        self.store, self.clock, self.delay = (
            services.store,
            services.clock,
            services.config.poll_ns,
        )

    def step(self, operation: Literal["send", "read", "quarantined_read"]) -> bool:
        due_filter = {
            "send": "i.state='READY'",
            "read": "i.state='READ' AND a.view!='QUARANTINED'",
            "quarantined_read": "i.state='READ' AND a.view='QUARANTINED'",
        }[operation]
        a = self.store.one(
            "SELECT a.*,o.payload,i.suppressed "
            "FROM cancel_intents i JOIN attempts a USING(inv) JOIN outbox o USING(inv) WHERE i.due<=? AND "
            + due_filter
            + " ORDER BY i.due,i.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        use_read = operation != "send"
        inv = json.loads(a["payload"])
        expected = Correlation(invocation_id=a["inv"], **inv["body_ref"])
        if use_read:
            reply = self.services.client.execution(a["eid"], expected=expected)
        else:
            with self.store.transaction() as tx:
                if not tx.db.execute(
                    "UPDATE cancel_intents SET state='READ' WHERE inv=? AND state='READY' AND due<=?",
                    (a["inv"], self.clock.now().t),
                ).rowcount:
                    return True
                intent = tx.db.execute(
                    "SELECT key,payload FROM cancel_intents WHERE inv=?", (a["inv"],)
                ).fetchone()
            reply = self.services.client.cancel(
                a["eid"], intent["payload"], key=intent["key"], expected=expected
            )
            self.services.cut("after_cancel")
        with self.store.transaction() as tx:
            if isinstance(reply, Valid) and not use_read:
                tx.db.execute(
                    "UPDATE cancel_intents SET receipt=? WHERE inv=?",
                    (jcs_bytes(reply.value), a["inv"]),
                )
            if (
                self.store.one(
                    "SELECT 1 FROM cancel_intents WHERE inv=? AND state='READ'",
                    (a["inv"],),
                )
                is None
            ):
                return True
            state = "READ"
            if isinstance(reply, Valid) and tx.apply_execution(a, reply):
                record = reply.value
                state = (
                    ("READ" if a["suppressed"] else "READY")
                    if record["cancel"]["state"] == "NONE"
                    else "REGISTERED"
                )
                if "result" in record:
                    state = "REGISTERED"
                    tx.db.execute(
                        "UPDATE attempts SET state='VERIFY',poll_at=0 WHERE inv=? AND state!='CLOSED'",
                        (a["inv"],),
                    )
                elif a["state"] == "RECONCILING":
                    tx.db.execute(
                        "UPDATE attempts SET state='DISPATCHED',poll_at=0 WHERE inv=? AND state='RECONCILING'",
                        (a["inv"],),
                    )
            elif not isinstance(reply, Valid):
                if not use_read and reply.advice.suppress_resend:
                    tx.db.execute(
                        "UPDATE cancel_intents SET suppressed=1 WHERE inv=?",
                        (a["inv"],),
                    )
                tx.db.execute(
                    "UPDATE attempts SET view='UNKNOWN' WHERE inv=? AND view!='QUARANTINED'",
                    (a["inv"],),
                )
                tx.event(a["task"], "cancel_uncertain", {"invocation_id": a["inv"]})
            tx.db.execute(
                "UPDATE cancel_intents SET state=?,due=? WHERE inv=? AND state='READ'",
                (state, self.clock.now().t + self.delay, a["inv"]),
            )
        return True

    def finalize(self) -> bool:
        ready = (
            "SELECT task,rev FROM tasks t WHERE state='CANCEL_REQUESTED' AND NOT EXISTS "
            "(SELECT 1 FROM attempts a WHERE a.task=t.task AND a.state NOT IN ('CLOSED','VERIFY') "
            "AND (a.eid IS NOT NULL OR a.state NOT IN ('ABSENT','REJECTED','BLOCKED')))"
        )
        task = self.store.one(ready + " ORDER BY t.rowid LIMIT 1")
        if task is None:
            return False
        with self.store.transaction() as tx:
            if not tx.db.execute(
                f"UPDATE tasks SET state='CANCEL_SETTLED' WHERE (task,rev) IN ({ready} AND t.task=? AND t.rev=?)",
                tuple(task),
            ).rowcount:
                return False
            tx.event(
                task["task"],
                "cancel_finalized",
                {"revision": task["rev"], "state": "CANCEL_SETTLED"},
            )
            return True
