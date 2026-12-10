from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import asdict
from sqlite3 import Row

from .canonical import jcs_bytes
from .contracts.operations import Valid
from .kernel import GuardSpec, Services, Stage
from .model import Document, GapReport, stamp
from .plan import PlanNode
from .ports import (
    AttemptPlan,
    BoundCall,
    Candidate,
    ExecutionScope,
    NodeBlocked,
    PendingScope,
    Permit,
    ReviewHold,
    Sending,
    ToolBinding,
)
from .runtime import Stamp, definitely_before, is_fresh
from .store.sqlite import Tx


class AbortAttempt(Exception):
    pass


def grounding(entities: list[Document]) -> list[Document]:
    """Compare entity bindings independently of their reobservation time."""
    return [
        {k: v for k, v in entity.items() if k != "observed_at"} for entity in entities
    ]


class Executor:
    def __init__(self, services: Services, binding: ToolBinding) -> None:
        self.services, self.binding = services, binding
        self.store, self.clock = services.store, services.clock
        self.world, self.client = services.ports.world, services.client
        self.contracts = services.ports.contracts
        self.cut = services.cut
        self.provided_guards: set[str] = set()
        self.guards: dict[Stage, list[GuardSpec]] = {}

    def install(self, guards: Sequence[GuardSpec]) -> None:
        seen = set()
        for guard in sorted(guards, key=lambda g: (g.priority, g.name)):
            identity = (guard.stage, guard.name)
            if identity in seen:
                raise ValueError(f"duplicate dispatch guard {identity}")
            seen.add(identity)
            if guard.provides is not None:
                self.provided_guards.add(guard.provides)
            self.guards.setdefault(guard.stage, []).append(guard)

    def resolve(
        self, task: Row, node: PlanNode, *, exclude_inv: str = ""
    ) -> BoundCall | GapReport:
        bound = self.binding.resolve(task, node, exclude_inv=exclude_inv)
        if isinstance(bound, BoundCall):
            for requirement in bound.required_guards:
                if requirement not in self.provided_guards:
                    return GapReport(
                        "CONDITIONAL",
                        f"harness/{requirement}_unavailable",
                        node.capability,
                        task["body"],
                    )
        return bound

    def scope_blocked(
        self, tx: Tx, body: str, bound: BoundCall, exclude_inv: str
    ) -> bool:
        scope = {r["resource_id"] for r in bound.invocation["bindings"]}
        for row in (
            *tx.ask(PendingScope, (body, exclude_inv)),
            *tx.ask(ExecutionScope, (body, exclude_inv)),
        ):
            held = {b["resource_id"] for b in json.loads(row["payload"])["bindings"]}
            for observed in tx.rows(
                "SELECT payload FROM execution_revisions WHERE eid=?", (row["eid"],)
            ):
                record = json.loads(observed["payload"])
                held.update(lease["resource_id"] for lease in record["leases"])
                held.update(record.get("result", {}).get("acquired_resources", []))
            if scope & held:
                return True
        return tx.resource_blocked(body, bound.invocation["bindings"])

    def admit(self, tx: Tx, c: Candidate, b: BoundCall) -> bool:
        return all(
            g.guard.admit(tx, c, b) for g in self.guards.get("admit", ())
        ) and not self.scope_blocked(tx, c.task["body"], b, "")

    def prepare(
        self,
        task: Row,
        node: PlanNode,
        authorize: Callable[[Tx, Document, list[Document]], bool] | None = None,
    ) -> bool:
        bound = self.resolve(task, node)
        args = (task["task"], task["rev"], node.id)
        c = Candidate(task, node)

        def review(tx: Tx) -> AttemptPlan | bool:
            current = tx.one(
                "SELECT 1 FROM tasks t JOIN nodes n USING(task,rev) WHERE t.task=? AND t.rev=? "
                "AND n.node=? AND t.state='ACTIVE' AND n.state='READY'",
                args,
            )
            if not current or tx.ask(NodeBlocked, args) or tx.ask(ReviewHold, c):
                return False
            if isinstance(bound, GapReport):
                tx.db.execute(
                    "UPDATE nodes SET state='BLOCKED',gap=? WHERE task=? AND rev=? AND node=?",
                    (jcs_bytes(asdict(bound)), *args),
                )
                tx.event(task["task"], "dispatch_blocked", asdict(bound))
                return True
            if authorize is None:
                return AttemptPlan(bound)
            return AttemptPlan(
                bound,
                after_freeze=lambda tx, inv: authorize(tx, inv, list(bound.clauses)),
            )

        return self.prepare_attempt(c, review)

    def prepare_attempt(
        self, candidate: Candidate, review: Callable[[Tx], AttemptPlan | bool]
    ) -> bool:
        try:
            with self.store.transaction() as tx:
                plan = review(tx)
                if isinstance(plan, bool):
                    return plan
                if not self.admit(tx, candidate, plan.bound):
                    return False
                if plan.before_freeze is not None:
                    plan.before_freeze(tx)
                inv = self.freeze(tx, candidate, plan.bound)
                if plan.after_freeze is not None and not plan.after_freeze(tx, inv):
                    raise AbortAttempt
                self.cut("before_attempt_commit")
        except AbortAttempt:
            return False
        self.cut("after_attempt_commit")
        return True

    def freeze(self, tx: Tx, c: Candidate, b: BoundCall) -> Document:
        task, node, bound = c.task, c.node, b
        args = (task["task"], task["rev"], node.id)
        num = tx.db.execute(
            "SELECT count(*)+1 FROM attempts WHERE task=? AND rev=? AND node=?",
            args,
        ).fetchone()[0]
        now = self.clock.now()
        inv = {
            **bound.invocation,
            "invocation_id": tx.new("inv"),
            "idempotency_key": tx.new("create"),
            "task_id": args[0],
            "goal_revision": args[1],
            "plan_node_id": node.id,
            "attempt": num,
            "issued_at": stamp(now),
            "start_deadline": stamp(
                now, bound.invocation["timeout"]["start_within_ms"] * 1_000_000
            ),
        }
        self.contracts.validate("./schemas/invocation.schema.json", inv)
        tx.db.execute(
            "INSERT OR IGNORE INTO card_pins VALUES(?,?,?)",
            (
                bound.card["schema_digest"],
                jcs_bytes(bound.card),
                jcs_bytes(bound.closure),
            ),
        )
        iid = inv["invocation_id"]
        tx.db.execute(
            "INSERT INTO attempts(inv,task,rev,node,number,state) VALUES(?,?,?,?,?,'FROZEN')",
            (iid, *args, num),
        )
        tx.db.execute(
            "INSERT INTO outbox(inv,key,payload) VALUES(?,?,?)",
            (iid, inv["idempotency_key"], jcs_bytes(inv)),
        )
        for guard in self.guards.get("freeze", ()):
            guard.guard.freeze(tx, c, bound, inv)
        tx.db.execute(
            "UPDATE nodes SET state='WAIT' WHERE task=? AND rev=? AND node=?", args
        )
        tx.event(task["task"], "attempt_frozen", inv)
        return inv

    def candidate(self) -> Row | None:
        selected_at = self.clock.now().t
        with self.store.snapshot() as view:
            for a in view.rows(
                "SELECT a.*,o.payload,n.definition,? AS selected_at FROM attempts a JOIN outbox o USING(inv) "
                "JOIN nodes n USING(task,rev,node) WHERE a.state='FROZEN' AND o.frozen=0 ORDER BY a.rowid",
                (selected_at,),
            ):
                if view.ask(NodeBlocked, (a["task"], a["rev"], a["node"])):
                    continue
                inv = json.loads(a["payload"])
                if not view.resource_blocked(
                    inv["body_ref"]["body_id"], inv["bindings"]
                ) and all(
                    g.guard.eligible(view, a) for g in self.guards.get("eligible", ())
                ):
                    return a
        return None

    def expired(self, permit: Permit, now: Stamp) -> bool:
        return permit.until is not None and not definitely_before(
            now, permit.until, self.clock
        )

    def send(self) -> bool:
        a = self.candidate()
        if a is None:
            return False
        inv = json.loads(a["payload"])
        deadline = Stamp.from_wire(inv["start_deadline"])
        send_create = self.client.prepare_create(
            a["payload"], key=inv["idempotency_key"]
        )
        sending = Sending(a, inv, False)
        before = self.guards.get("before_send", ())
        permits = {g.name: g.guard.before_send(sending) for g in before}
        task = self.store.one("SELECT * FROM tasks WHERE task=?", (a["task"],))
        assert task is not None
        node = PlanNode.from_dict(json.loads(a["definition"]))
        bound = self.resolve(task, node)
        with self.store.transaction() as tx:
            if not self._send_allowed(tx, task, sending, bound, permits):
                self._withdraw(tx, a)
                return True
            tx.db.execute(
                "UPDATE attempts SET state='CREATE_POSSIBLY_SENT' WHERE inv=?",
                (a["inv"],),
            )
            tx.event(a["task"], "create_send", inv)
        self.cut("after_send_intent")
        sending = Sending(a, inv, True)
        if not definitely_before(self.clock.now(), deadline, self.clock):
            with self.store.transaction() as tx:
                self._withdraw(tx, a, after_handoff=True)
            return True
        expired = [g for g in before if self.expired(permits[g.name], self.clock.now())]
        if expired:
            try:
                for g in expired:
                    permits[g.name] = g.guard.before_send(sending)
            except OSError:
                with self.store.transaction() as tx:
                    self._withdraw(tx, a, after_handoff=True)
                raise
            bound = self.resolve(task, node, exclude_inv=a["inv"])
            with self.store.transaction() as tx:
                if not self._send_allowed(tx, task, sending, bound, permits):
                    self._withdraw(tx, a, after_handoff=True)
                    return True
        now = self.clock.now()
        if not definitely_before(now, deadline, self.clock) or any(
            not p.allowed or self.expired(p, now) for p in permits.values()
        ):
            with self.store.transaction() as tx:
                self._withdraw(tx, a, after_handoff=True)
            return True
        reply = send_create()
        self.cut("after_create")
        with self.store.transaction() as tx:
            if isinstance(reply, Valid):
                tx.apply_admission(a, reply)
            else:
                changed = tx.db.execute(
                    "UPDATE attempts SET state='RECONCILING',view='UNKNOWN' WHERE inv=? "
                    "AND state='CREATE_POSSIBLY_SENT' AND admission IS NULL",
                    (a["inv"],),
                )
                tx.event(
                    a["task"],
                    "transport_unknown" if changed.rowcount else "late_create_reply",
                    {"invocation_id": a["inv"], "reason": reply.reason},
                )
            for g in self.guards.get("after_send", ()):
                g.guard.after_send(tx, sending, reply)
            self.cut("before_admission_commit")
        return True

    def _send_allowed(
        self,
        tx: Tx,
        task: Row,
        s: Sending,
        bound: BoundCall | GapReport,
        permits: dict[str, Permit],
    ) -> bool:
        a, inv = s.attempt, s.invocation
        current = tx.one(
            "SELECT 1 FROM tasks t JOIN attempts a USING(task,rev) JOIN outbox o USING(inv) "
            "WHERE a.inv=? AND t.state='ACTIVE' AND o.frozen=0 AND a.state=?",
            (a["inv"], "CREATE_POSSIBLY_SENT" if s.after_handoff else "FROZEN"),
        )
        return (
            current is not None
            and task["rev"] == a["rev"]
            and task["state"] == "ACTIVE"
            and not tx.ask(NodeBlocked, (a["task"], a["rev"], a["node"]))
            and isinstance(bound, BoundCall)
            and all(
                g.guard.allow_send(tx, s, bound, permits.get(g.name, Permit(True)))
                for g in self.guards.get("allow_send", ())
            )
            and not self.scope_blocked(
                tx, task["body"], bound, a["inv"] if s.after_handoff else ""
            )
            and all(
                bound.invocation.get(k) == inv.get(k)
                for k in (
                    "body_ref",
                    "safety",
                    "bindings",
                    "handoff_refs",
                    "capability_ref",
                )
            )
            and all(
                grounding(bound.invocation[k]) == grounding(inv[k])
                for k in ("targets", "forbidden_targets")
            )
            and all(
                is_fresh(
                    Stamp.from_wire(e["observed_at"]),
                    self.services.config.age_ms * 1_000_000,
                    self.clock,
                )
                for e in inv["targets"] + inv["forbidden_targets"]
            )
            and all(
                p.allowed and not self.expired(p, self.clock.now())
                for p in permits.values()
            )
            and bool(
                definitely_before(
                    self.clock.now(), Stamp.from_wire(inv["start_deadline"]), self.clock
                )
            )
        )

    def _withdraw(self, tx: Tx, a: Row, *, after_handoff: bool = False) -> None:
        if not tx.db.execute(
            "UPDATE attempts SET state='BLOCKED' WHERE inv=? AND state=? AND eid IS NULL",
            (a["inv"], "CREATE_POSSIBLY_SENT" if after_handoff else "FROZEN"),
        ).rowcount:
            return
        tx.db.execute(
            "UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=? AND state='WAIT'",
            (a["task"], a["rev"], a["node"]),
        )
        tx.event(a["task"], "dispatch_denied", {"invocation_id": a["inv"]})
        if after_handoff:
            tx.event(a["task"], "withdrawn_unsent", {"invocation_id": a["inv"]})
