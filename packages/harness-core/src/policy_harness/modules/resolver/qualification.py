import json
import sqlite3
from dataclasses import replace

from ...kernel import Guard, Services
from ...model import GapReport
from ...plan import PlanNode
from ...ports import BoundCall, Candidate, LiveRead, Permit, ResourceAccounted, Sending
from ...runtime import Stamp, is_fresh
from ...store.sqlite import Tx
from .binding import Resolver

_ACTIVE_CALLS = (
    "FROM attempts a JOIN tasks t USING(task) JOIN outbox o USING(inv) WHERE t.body=? "
    "AND a.state IN ('DISPATCHED','RECONCILING','CREATE_POSSIBLY_SENT')"
)


class Qualification(Guard):
    def __init__(self, services: Services, resolver: Resolver) -> None:
        self.world, self.store, self.resolver = (
            services.ports.world,
            services.store,
            resolver,
        )

    def resolve(
        self, task: sqlite3.Row, node: PlanNode, *, exclude_inv: str = ""
    ) -> BoundCall | GapReport:
        intent = json.loads(task["intent"])
        ctx = self.world.context(task["body"], task["task"], task["rev"], intent)
        if ctx.body.get("body_id") != task["body"]:
            return GapReport(
                "CONDITIONAL", "resolver/body_mismatch", node.capability, task["body"]
            )
        bound = self.resolver.resolve(node, ctx, intent)
        if isinstance(bound, BoundCall):
            for b in bound.invocation["bindings"]:
                if b["access"] not in ("DEPEND", "TAKEOVER"):
                    continue
                known = self.store.one(
                    "SELECT token FROM handoffs WHERE body=? AND profile=? AND rid=? AND controller=?",
                    (
                        task["body"],
                        ctx.body["profile_revision"],
                        b["resource_id"],
                        ctx.snapshot["controller_epoch"],
                    ),
                )
                if not known or known["token"] != ctx.tokens.get(b["resource_id"]):
                    return GapReport(
                        "CONDITIONAL",
                        "resolver/handoff_unproven",
                        node.capability,
                        task["body"],
                    )
            active = self.store.rows(
                "SELECT a.inv,o.payload " + _ACTIVE_CALLS + " AND a.inv!=?",
                (task["body"], exclude_inv),
            )
            if not self.resolver.compatible(
                ctx,
                bound.invocation,
                [json.loads(r["payload"]) for r in active],
                lambda predicate, params: self.world.measure(
                    task["task"], task["rev"], predicate, params
                ),
            ):
                return GapReport(
                    "CONDITIONAL",
                    "resolver/body_combination",
                    node.capability,
                    task["body"],
                )
            bound = replace(bound, peers=frozenset(r["inv"] for r in active))
        return bound

    def peers_match(
        self, tx: Tx, body: str, bound: BoundCall, exclude_inv: str
    ) -> bool:
        peers = tx.rows(
            "SELECT a.inv " + _ACTIVE_CALLS + " AND a.inv!=?", (body, exclude_inv)
        )
        return {row["inv"] for row in peers} == bound.peers

    def admit(self, tx: Tx, c: Candidate, b: BoundCall) -> bool:
        return self.peers_match(tx, c.task["body"], b, "")

    def allow_send(
        self, tx: Tx, s: Sending, b: BoundCall | GapReport, permit: Permit
    ) -> bool:
        return isinstance(b, BoundCall) and self.peers_match(
            tx,
            s.invocation["body_ref"]["body_id"],
            b,
            s.attempt["inv"] if s.after_handoff else "",
        )


def live_read(tx: Tx, event: LiveRead) -> None:
    if event.qualified:
        return
    a, inv, execution = event.attempt, event.invocation, event.execution
    live = execution["core_evidence"]
    if (
        execution["state"] in ("ADMITTED", "RUNNING")
        and execution["cancel"]["state"] == "NONE"
        and live["availability"] == "AVAILABLE"
        and live["protection_epoch"] > inv["safety"]["expected_protection_epoch"]
        and is_fresh(
            Stamp.from_wire(live["captured_at"]),
            event.age_ms * 1_000_000,
            event.clock,
        )
        and tx.fence_outbox(a["task"], a["inv"])
    ):
        tx.db.execute(
            "UPDATE nodes SET state='BLOCKED' WHERE task=? AND rev=? AND node=? AND state='WAIT'",
            (a["task"], a["rev"], a["node"]),
        )
        tx.event(
            a["task"],
            "dispatch_denied",
            {
                "invocation_id": a["inv"],
                "reason": "protection_epoch_changed",
            },
        )


def accounted(tx: Tx, e: ResourceAccounted) -> None:
    tx.db.execute(
        "INSERT INTO handoffs VALUES(?,?,?,?,?,?,?) ON CONFLICT(body,profile,rid) DO UPDATE SET "
        "controller=excluded.controller,generation=excluded.generation,token=excluded.token,source=excluded.source "
        "WHERE (excluded.controller,excluded.generation) >= (handoffs.controller,handoffs.generation)",
        (e.body, e.profile, e.rid, e.controller, e.generation, e.token, e.record),
    )
