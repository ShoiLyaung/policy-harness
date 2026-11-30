"""Recover operation outcomes only through validated ledger reads."""

import json
from collections.abc import Callable

from .contracts.operations import Correlation, Valid
from .evidence import resource_index
from .executor import Executor
from .model import Document
from .runtime import Clock, Stamp, definitely_before, is_fresh
from .s1.client import InvocationLookup


class AbsenceProof:
    def __init__(
        self,
        clock: Clock,
        excludes_prior: Callable[[Document, Document], bool] | None = None,
    ) -> None:
        self.clock = clock
        self.excludes_prior = excludes_prior

    def holds(self, inv: Document, reply: Valid[InvocationLookup]) -> bool:
        value = reply.value
        if (
            value["status"] != "ABSENT"
            or value["invocation_id"] != inv["invocation_id"]
        ):
            return False
        read = Stamp(**dict(value["checked_at"]))  # type: ignore[arg-type]
        issued, deadline = Stamp(**inv["issued_at"]), Stamp(**inv["start_deadline"])
        coverage = Stamp(**dict(value["ledger_covered_from"]))  # type: ignore[arg-type]
        lower = self.clock.bounds(issued, issued.clock_domain)
        upper = self.clock.bounds(coverage, issued.clock_domain)
        body: Document = dict(value["core_evidence"])
        if (
            not definitely_before(deadline, read, self.clock)
            or lower is None
            or upper is None
            or upper.upper > lower.lower
            or not is_fresh(read, 250_000_000, self.clock)
            or body["availability"] != "AVAILABLE"
            or body["boot_fenced"]
            or body["body_ref"] != inv["body_ref"]
            or not is_fresh(Stamp(**body["captured_at"]), 250_000_000, self.clock)
        ):
            return False
        rows = resource_index(body["resources"])
        if rows is None:
            return False
        for binding in inv["bindings"]:
            row = rows.get(binding["resource_id"])
            if (
                not row
                or row["stable"] != "TRUE"
                or row["active_claims"]
                or row["dependent_execution_ids"]
                or row["protection_ids"]
            ):
                return False
        return self.excludes_prior is not None and self.excludes_prior(inv, body)


class Reconciler:
    def __init__(self, executor: Executor, delay_ns: int) -> None:
        self.executor, self.store, self.clock = executor, executor.store, executor.clock
        self.delay = delay_ns
        self.absence = AbsenceProof(self.clock)

    def step(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) WHERE a.state IN "
            "('RECONCILING','CREATE_POSSIBLY_SENT') AND a.poll_at<=? ORDER BY a.poll_at,a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return self.cancel(quarantined_read=True)
        inv = json.loads(a["payload"])
        reply = self.executor.client.lookup(
            a["inv"],
            body_id=inv["body_ref"]["body_id"],
            resource_ids=[r["resource_id"] for r in inv["bindings"]],
            expected=Correlation(execution_id=a["eid"], **inv["body_ref"]),
        )
        proven = isinstance(reply, Valid) and self.absence.holds(inv, reply)
        with self.store.transaction() as tx:
            tx.db.execute(
                "UPDATE attempts SET poll_at=? WHERE inv=? AND state IN ('RECONCILING','CREATE_POSSIBLY_SENT')",
                (self.clock.now().t + self.delay, a["inv"]),
            )
            if isinstance(reply, Valid):
                tx.apply_lookup(a, reply, proven)
            else:
                tx.db.execute(
                    "UPDATE attempts SET view='UNKNOWN' WHERE inv=? AND state IN ('RECONCILING','CREATE_POSSIBLY_SENT')",
                    (a["inv"],),
                )
                tx.event(
                    a["task"],
                    "lookup_uncertain",
                    {"invocation_id": a["inv"], "reason": reply.reason},
                )
        return True

    def cancel(
        self, *, quarantined_read: bool = False, initial_only: bool = False
    ) -> bool:
        # A quarantine can delay reconciliation, never the first durable stop.
        # Its read lane shares the cancel intent's persisted backoff.
        due_filter = (
            "i.state='READ' AND a.view='QUARANTINED' AND i.due<=?"
            if quarantined_read
            else "(i.state IS NULL OR (i.due<=? AND (i.state='READY' OR (i.state='READ' AND a.view!='QUARANTINED'))))"
        )
        if initial_only:
            due_filter = "(i.state IS NULL OR (i.state='READY' AND i.due<=?))"
        a = self.store.one(
            "SELECT a.*,o.payload,i.state AS cancel_state,i.suppressed "
            "FROM attempts a JOIN outbox o USING(inv) LEFT JOIN cancel_intents i USING(inv) "
            "WHERE a.eid IS NOT NULL AND o.frozen=1 AND (a.state!='CLOSED' OR i.state IN ('READY','READ')) AND "
            + due_filter
            + " ORDER BY CASE WHEN i.state='READY' THEN 0 WHEN i.state IS NULL THEN 1 ELSE 2 END,coalesce(i.due,0),a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        use_read = a["cancel_state"] == "READ"
        inv = json.loads(a["payload"])
        expected = Correlation(invocation_id=a["inv"], **inv["body_ref"])
        if use_read:
            reply = self.executor.client.execution(a["eid"], expected=expected)
        else:
            with self.store.transaction() as tx:
                tx.ensure_cancel(a["inv"], a["eid"])
                if not tx.db.execute(
                    "UPDATE cancel_intents SET state='READ' WHERE inv=? AND state='READY' AND due<=?",
                    (a["inv"], self.clock.now().t),
                ).rowcount:
                    return True
                intent = tx.db.execute(
                    "SELECT key,payload FROM cancel_intents WHERE inv=?", (a["inv"],)
                ).fetchone()
            reply = self.executor.client.cancel(
                a["eid"], intent["payload"], key=intent["key"], expected=expected
            )
            self.executor.cut("after_cancel")
        with self.store.transaction() as tx:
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
                    if record["cancel"]["state"] in ("NONE", "TOO_LATE"):
                        state = "NOT_APPLIED"
                    tx.db.execute(
                        "UPDATE attempts SET state='VERIFY',poll_at=0 WHERE inv=? AND state!='CLOSED'",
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
