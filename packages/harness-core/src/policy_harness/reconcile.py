"""Read authoritative ledgers after uncertain delivery. Retry advice never enters these decisions."""

import json
import sqlite3
from enum import IntEnum
from typing import Protocol

from .contracts.operations import Correlation, Valid
from .model import Wire, stamp
from .runtime import Clock, is_fresh
from .s1.client import CoreExecutionClient
from .store import Store


class ReadLane(IntEnum):
    INITIAL = 0
    POLL = 1
    BACKOFF = 2


class PriorGrantPolicy(Protocol):
    def __call__(self, inv: Wire, snapshot: Wire) -> bool: ...


def absence_proven(
    inv: Wire, lookup: Wire, clock: Clock, excludes: PriorGrantPolicy
) -> bool:
    domain = inv["issued_at"]["clock_domain"]
    checked, deadline, covered, issued = (
        clock.bounds(stamp(v), domain)
        for v in (
            lookup["checked_at"],
            inv["start_deadline"],
            lookup["ledger_covered_from"],
            inv["issued_at"],
        )
    )
    if checked is None or deadline is None or covered is None or issued is None:
        return False
    evidence = lookup["core_evidence"]
    if (
        checked.lower <= deadline.upper
        or covered.upper > issued.lower
        or evidence.get("body_ref") != inv["body_ref"]
        or evidence.get("boot_fenced", True)
        or not is_fresh(stamp(lookup["checked_at"]), 250_000_000, clock)
        or not is_fresh(stamp(evidence["captured_at"]), 250_000_000, clock)
    ):
        return False
    resources = {r["resource_id"]: r for r in evidence["resources"]}
    if len(resources) != len(evidence["resources"]):
        return False
    for binding in inv["bindings"]:
        row = resources.get(binding["resource_id"])
        if (
            not row
            or row["active_claims"]
            or row["dependent_execution_ids"]
            or row["protection_ids"]
            or row["stable"] != "TRUE"
        ):
            return False
    return excludes(inv, evidence)


class Reconciler:
    def __init__(
        self,
        store: Store,
        client: CoreExecutionClient,
        clock: Clock,
        prior_grants: PriorGrantPolicy | None = None,
    ) -> None:
        self.store, self.client, self.clock = store, client, clock
        self.prior_grants = prior_grants

    def defer(self, inv: str, *, backoff: bool = True) -> None:
        self.store.schedule_read(inv, self.clock.now().t + 10_000_000, backoff=backoff)

    def lookup(self, row: sqlite3.Row) -> None:
        inv = json.loads(row["invocation"])
        identity = row["inv"]
        reply = self.client.lookup(
            identity,
            body_id=inv["body_ref"]["body_id"],
            resource_ids=tuple(b["resource_id"] for b in inv["bindings"]),
            expected=Correlation(execution_id=row["execution"], **inv["body_ref"]),
        )
        closed = (
            isinstance(reply, Valid)
            and reply.value["status"] == "ABSENT"
            and self.prior_grants is not None
            and absence_proven(inv, dict(reply.value), self.clock, self.prior_grants)
        )
        with self.store.transaction():
            if not isinstance(reply, Valid):
                self.defer(identity)
                return
            doc = reply.value
            if row["execution"] and doc["status"] != "ADMITTED":
                self.defer(identity)
                self.store.event(
                    row["task"], "mapping_conflict", {"invocation_id": identity}
                )
                return
            self.store.apply_lookup(identity, reply)
            if doc["status"] == "ADMITTED":
                self.store.db.execute(
                    "INSERT OR IGNORE INTO pending_execution_reads VALUES(?)",
                    (identity,),
                )
                self.store.db.execute(
                    "DELETE FROM read_schedule WHERE inv=?", (identity,)
                )
            self.store.event(row["task"], "lookup_read", dict(doc))
            if doc["status"] == "REJECTED":
                self.store.queue_control(identity, "END")
                self.store.db.execute(
                    "UPDATE cancel_intents SET state='NO_EXECUTION' WHERE inv=? AND state IN ('QUEUED','READ')",
                    (identity,),
                )
            if doc["status"] in ("PENDING", "ABSENT"):
                if closed:
                    self.store.db.execute(
                        "UPDATE attempts SET state='ABSENCE_PROVEN' WHERE inv=?",
                        (identity,),
                    )
                    self.store.queue_control(identity, "END")
                    self.store.db.execute(
                        "UPDATE cancel_intents SET state='NO_EXECUTION' WHERE inv=? AND state IN ('QUEUED','READ')",
                        (identity,),
                    )
                    self.store.db.execute(
                        """UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=? AND state='ACTIVE'
                           AND EXISTS (SELECT 1 FROM tasks WHERE id=? AND revision=? AND state IN ('ACTIVE','REOBSERVE'))""",
                        (row["task"], row["rev"], row["node"], row["task"], row["rev"]),
                    )
                    self.store.db.execute(
                        "UPDATE tasks SET state='REOBSERVE' WHERE id=? AND revision=? AND state='ACTIVE'",
                        (row["task"], row["rev"]),
                    )
                else:
                    self.defer(identity)

    def cancel_step(
        self, lane: str | None = None, *, read_lane: ReadLane | None = None
    ) -> bool:
        db = self.store.db
        row = db.execute(
            """SELECT c.*,a.execution,a.invocation,a.task,a.rev FROM cancel_intents c
            JOIN attempts a ON a.inv=c.inv WHERE a.execution IS NOT NULL AND c.state IN ('QUEUED','READ') AND c.due<=? AND (? IS NULL OR c.state=?) AND (? IS NULL OR (CASE WHEN c.due=0 THEN 0 ELSE 1+c.backoff END)=?)
            ORDER BY c.rowid LIMIT 1""",
            (self.clock.now().t, lane, lane, read_lane, read_lane),
        ).fetchone()
        if row is None:
            return False
        inv = json.loads(row["invocation"])
        expected = Correlation(invocation_id=row["inv"], **inv["body_ref"])
        eid = row["execution"]
        if row["state"] == "QUEUED":
            payload = {
                "protocol_version": "1.0.0",
                "execution_id": eid,
                "idempotency_key": row["key"],
            }
            with self.store.transaction():
                db.execute(
                    "UPDATE cancel_intents SET state='READ' WHERE key=?", (row["key"],)
                )
            reply = self.client.cancel(eid, payload, key=row["key"], expected=expected)
        else:
            reply = self.client.execution(eid, expected=expected)
        with self.store.transaction():
            state, due = "READ", self.clock.now().t + 10_000_000
            suppressed = row["suppressed"]
            if isinstance(reply, Valid):
                self.store.apply_execution(row["inv"], reply)
                doc = reply.value
                self.store.event(row["task"], "cancel_read", dict(doc))
                if "result" in doc:
                    not_applied = doc["cancel"]["state"] in ("NONE", "TOO_LATE")
                    state = "NOT_APPLIED" if not_applied else "DONE"
                    if not_applied:
                        self.store.event(
                            row["task"],
                            "cancel_not_applied",
                            {
                                "invocation_id": row["inv"],
                                "execution_id": eid,
                                "execution_state": doc["state"],
                                "revision": row["rev"],
                                "cancel_state": doc["cancel"]["state"],
                            },
                        )
                    db.execute(
                        "UPDATE attempts SET state='CANCEL_SETTLING' WHERE inv=? AND state NOT IN ('RECONCILED','CLOSED')",
                        (row["inv"],),
                    )
                    self.store.queue_control(
                        row["inv"],
                        "REVOKE"
                        if doc["cancel"]["state"] in ("ACCEPTED", "COMPLETED")
                        else "END",
                    )
                elif doc["cancel"]["state"] == "NONE" and not suppressed:
                    state = "QUEUED"
            elif row["state"] == "QUEUED":
                suppressed = int(reply.advice.suppress_resend)
            db.execute(
                "UPDATE cancel_intents SET state=?,due=?,suppressed=?,backoff=? WHERE key=?",
                (
                    state,
                    due,
                    suppressed,
                    int(
                        not isinstance(reply, Valid)
                        or (
                            state == "READ"
                            and suppressed
                            and reply.value["cancel"]["state"] == "NONE"
                        )
                    ),
                    row["key"],
                ),
            )
        return True
