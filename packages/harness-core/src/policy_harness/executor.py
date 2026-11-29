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
from .runtime import Clock, Stamp, definitely_before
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
        return self.resolver.resolve(node, ctx, intent)

    def fenced(self, task: sqlite3.Row, bound: BoundCall) -> bool:
        scope = {r["resource_id"] for r in bound.invocation["bindings"]}
        pending = self.store.rows(
            "SELECT o.payload FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) "
            "WHERE t.body=? AND (a.state IN ('RECONCILING','CREATE_POSSIBLY_SENT') OR a.view='QUARANTINED')",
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
            "JOIN nodes n USING(task,rev,node) WHERE a.state='FROZEN' AND o.frozen=0 ORDER BY a.rowid LIMIT 1"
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
            if (
                task["rev"] != a["rev"]
                or task["state"] != "ACTIVE"
                or frozen
                or isinstance(bound, GapReport)
                or self.fenced(task, bound)
                or bound.invocation["safety"] != inv["safety"]
                or bound.invocation["bindings"] != inv["bindings"]
                or bound.invocation.get("handoff_refs") != inv.get("handoff_refs")
                or bound.invocation["capability_ref"] != inv["capability_ref"]
                or not definitely_before(
                    self.clock.now(), Stamp(**inv["start_deadline"]), self.clock
                )
            ):
                tx.db.execute(
                    "UPDATE attempts SET state='BLOCKED' WHERE inv=?", (a["inv"],)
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
