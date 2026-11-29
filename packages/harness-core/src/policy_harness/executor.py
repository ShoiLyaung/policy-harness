import json
import sqlite3
from collections.abc import Callable
from dataclasses import asdict

from .briefs import BriefScheduler
from .canonical import jcs_bytes
from .context import World
from .contracts.operations import Valid
from .model import Document, GapReport, stamp
from .plan import PlanNode
from .resolver import BoundCall, Resolver
from .runtime import Clock, Stamp, definitely_before, is_fresh
from .s1.client import CoreExecutionClient
from .store import Store
from .store.sqlite import Tx


def noop(point: str) -> None:
    pass


class Executor:
    def __init__(
        self,
        store: Store,
        resolver: Resolver,
        briefs: BriefScheduler,
        client: CoreExecutionClient,
        world: World,
        clock: Clock,
        cut: Callable[[str], None] = noop,
    ) -> None:
        self.store, self.resolver, self.briefs, self.client, self.world, self.clock = (
            store,
            resolver,
            briefs,
            client,
            world,
            clock,
        )
        self.cut = cut

    def resolve(self, task: sqlite3.Row, node: PlanNode) -> BoundCall | GapReport:
        intent = json.loads(task["intent"])
        ctx = self.world.context(task["body"], task["task"], task["rev"], intent)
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
        return bound

    def fenced(self, task: sqlite3.Row, bound: BoundCall) -> bool:
        scope = {r["resource_id"] for r in bound.invocation["bindings"]}
        pending = self.store.rows(
            "SELECT o.payload FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) "
            "WHERE t.body=? AND (a.state IN ('RECONCILING','CREATE_POSSIBLY_SENT') OR (a.view='QUARANTINED' AND NOT EXISTS (SELECT 1 FROM resource_fences f WHERE f.cause=a.eid)))",
            (task["body"],),
        )
        if any(
            scope.intersection(b["resource_id"] for b in json.loads(row[0])["bindings"])
            for row in pending
        ):
            return True
        for b in bound.invocation["bindings"]:
            if self.store.one(
                "SELECT 1 FROM resource_fences WHERE body=? AND rid IN (?, '*')",
                (task["body"], b["resource_id"]),
            ):
                return True
        return False

    def prepare(
        self,
        task: sqlite3.Row,
        node: PlanNode,
        authorize: Callable[[Tx, Document, list[Document]], bool] | None = None,
    ) -> bool:
        bound = self.resolve(task, node)
        args = (task["task"], task["rev"], node.id)
        with self.store.transaction() as tx:
            current = self.store.one(
                "SELECT state FROM tasks WHERE task=? AND rev=?", args[:2]
            )
            if not current or current[0] != "ACTIVE":
                return False
            if isinstance(bound, GapReport):
                tx.db.execute(
                    "UPDATE nodes SET state='BLOCKED',gap=? WHERE task=? AND rev=? AND node=?",
                    (jcs_bytes(asdict(bound)), *args),
                )
                tx.event(task["task"], "dispatch_blocked", asdict(bound))
                return True
            if self.fenced(task, bound):
                return False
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
            self.resolver.registry.contracts.validate(
                "./schemas/invocation.schema.json", inv
            )
            brief = self.briefs.freeze(tx, inv, bound.clauses)
            if authorize and not authorize(tx, inv, bound.clauses):
                return False
            tx.db.execute(
                "INSERT OR IGNORE INTO card_pins VALUES(?,?,?)",
                (
                    bound.card["schema_digest"],
                    jcs_bytes(bound.card),
                    jcs_bytes(self.resolver.registry.bundles),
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
            tx.db.execute(
                "INSERT INTO briefs VALUES(?,?,?,?, 'FROZEN')",
                (iid, brief["brief_id"], jcs_bytes(brief), now.t),
            )
            tx.db.execute(
                "UPDATE nodes SET state='WAIT' WHERE task=? AND rev=? AND node=?", args
            )
            tx.event(task["task"], "attempt_frozen", inv)
            self.cut("before_attempt_commit")
        self.cut("after_attempt_commit")
        return True

    def send(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload,n.definition FROM attempts a JOIN outbox o USING(inv) "
            "JOIN nodes n USING(task,rev,node) JOIN briefs b USING(inv) WHERE a.state='FROZEN' AND o.frozen=0 AND NOT EXISTS(SELECT 1 FROM node_fences nf WHERE (nf.task,nf.rev,nf.node)=(a.task,a.rev,a.node)) AND (b.state='FROZEN' OR b.due<=?) AND NOT EXISTS (SELECT 1 FROM resource_fences f, json_each(CAST(o.payload AS TEXT),'$.bindings') bind WHERE f.body=json_extract(CAST(o.payload AS TEXT),'$.body_ref.body_id') AND f.rid IN ('*',json_extract(bind.value,'$.resource_id'))) ORDER BY a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        self.briefs.deliver(a)
        self.cut("after_brief_push")
        task = self.store.one("SELECT * FROM tasks WHERE task=?", (a["task"],))
        assert task is not None
        bound = self.resolve(task, PlanNode(**json.loads(a["definition"])))
        inv = json.loads(a["payload"])
        with self.store.transaction() as tx:
            frozen = tx.db.execute(
                "SELECT frozen FROM outbox WHERE inv=?", (a["inv"],)
            ).fetchone()[0]
            current = self.store.one(
                "SELECT rev,state FROM tasks WHERE task=?", (a["task"],)
            )
            if (
                current is None
                or current["rev"] != a["rev"]
                or current["state"] != "ACTIVE"
                or task["rev"] != a["rev"]
                or task["state"] != "ACTIVE"
                or frozen
                or self.store.one(
                    "SELECT 1 FROM node_fences WHERE task=? AND rev=? AND node=?",
                    (a["task"], a["rev"], a["node"]),
                )
                is not None
                or isinstance(bound, GapReport)
                or self.fenced(task, bound)
                or bound.invocation["safety"] != inv["safety"]
                or bound.invocation["bindings"] != inv["bindings"]
                or bound.invocation.get("handoff_refs") != inv.get("handoff_refs")
                or bound.invocation["capability_ref"] != inv["capability_ref"]
                or any(
                    not is_fresh(
                        Stamp(**e["observed_at"]),
                        self.resolver.age_ms * 1_000_000,
                        self.clock,
                    )
                    for e in inv["targets"] + inv["forbidden_targets"]
                )
                or not definitely_before(
                    self.clock.now(), Stamp(**inv["start_deadline"]), self.clock
                )
            ):
                tx.db.execute(
                    "UPDATE attempts SET state='BLOCKED' WHERE inv=?", (a["inv"],)
                )
                tx.db.execute(
                    "UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=? AND state='WAIT'",
                    (a["task"], a["rev"], a["node"]),
                )
                tx.event(a["task"], "dispatch_denied", {"invocation_id": a["inv"]})
                return True
            tx.db.execute(
                "UPDATE attempts SET state='CREATE_POSSIBLY_SENT' WHERE inv=?",
                (a["inv"],),
            )
            tx.event(a["task"], "create_send", inv)
        self.cut("after_send_intent")
        reply = self.client.create(a["payload"], key=inv["idempotency_key"])
        self.cut("after_create")
        with self.store.transaction() as tx:
            if isinstance(reply, Valid):
                tx.apply_admission(a, reply)
            else:
                tx.db.execute(
                    "UPDATE attempts SET state='RECONCILING',view='UNKNOWN' WHERE inv=?",
                    (a["inv"],),
                )
                tx.event(
                    a["task"],
                    "transport_unknown",
                    {"invocation_id": a["inv"], "reason": reply.reason},
                )
            self.cut("before_admission_commit")
        return True
