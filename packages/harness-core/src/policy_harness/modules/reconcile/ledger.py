"""Recover operation outcomes only through validated ledger reads."""

import json
import sqlite3
from collections.abc import Callable

from ...contracts.operations import Correlation, Valid
from ...evidence import resource_index
from ...kernel import Services
from ...model import Document
from ...runtime import Clock, Stamp, definitely_before, is_fresh
from ...s1.client import InvocationLookup
from ...store.sqlite import Tx


class AbsenceProof:
    def __init__(
        self,
        clock: Clock,
        age_ms: int,
        excludes_prior: Callable[[Document, Document], bool] | None = None,
    ) -> None:
        self.clock, self.age_ms = clock, age_ms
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
            or not is_fresh(read, self.age_ms * 1_000_000, self.clock)
            or body["availability"] != "AVAILABLE"
            or body["boot_fenced"]
            or body["body_ref"] != inv["body_ref"]
            or not is_fresh(
                Stamp(**body["captured_at"]), self.age_ms * 1_000_000, self.clock
            )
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


def apply_lookup(
    tx: Tx, attempt: sqlite3.Row, reply: Valid[InvocationLookup], proven_absence: bool
) -> None:
    value = reply.value
    if reply.op != "lookupInvocation" or value["invocation_id"] != attempt["inv"]:
        raise ValueError("lookup binding mismatch")
    a = tx.current_attempt(attempt["inv"])
    tx.event(a["task"], "lookup_read", dict(value))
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
    if a["admission"] in ("ADMITTED", "REJECTED") and value["status"] != a["admission"]:
        tx.db.execute("UPDATE attempts SET view='QUARANTINED' WHERE inv=?", (a["inv"],))
        tx.event(a["task"], "ledger_conflict", {"invocation_id": a["inv"]})
        return
    if value["status"] != "ABSENT":
        if not tx.merge_admission(
            a, value["status"], value.get("execution_id"), from_lookup=True
        ):
            return
        if value["status"] == "ADMITTED":
            tx.db.execute("UPDATE attempts SET poll_at=0 WHERE inv=?", (a["inv"],))
    elif proven_absence and a["admission"] is None:
        tx.db.execute("DELETE FROM resume_checks WHERE inv=?", (a["inv"],))
        tx.db.execute(
            "UPDATE attempts SET state='ABSENT',view='CURRENT' WHERE inv=?",
            (a["inv"],),
        )
        tx.db.execute(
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
        tx.event(a["task"], "absence_proven", {"invocation_id": a["inv"]})
    else:
        tx.db.execute(
            "UPDATE attempts SET state='RECONCILING',view='UNKNOWN' WHERE inv=?",
            (a["inv"],),
        )

    tx.save_body(a["inv"], value["core_evidence"])


class Reconciler:
    apply_lookup = staticmethod(apply_lookup)

    def __init__(self, services: Services) -> None:
        self.services = services
        self.store, self.clock, self.delay = (
            services.store,
            services.clock,
            services.config.poll_ns,
        )
        self.absence = AbsenceProof(self.clock, services.config.age_ms)

    def step(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) WHERE a.state IN "
            "('RECONCILING','CREATE_POSSIBLY_SENT') AND a.poll_at<=? ORDER BY a.poll_at,a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        inv = json.loads(a["payload"])
        reply = self.services.client.lookup(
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
                apply_lookup(tx, a, reply, proven)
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
