import json
import sqlite3
from collections.abc import Callable
from dataclasses import asdict, replace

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


def grounding(entities: list[Document]) -> list[Document]:
    """Compare entity bindings independently of their reobservation time."""
    return [
        {k: v for k, v in entity.items() if k != "observed_at"} for entity in entities
    ]


def noop(point: str) -> None:
    pass


_ACTIVE_CALLS = (
    "FROM attempts a JOIN tasks t USING(task) JOIN outbox o USING(inv) WHERE t.body=? "
    "AND a.state IN ('DISPATCHED','RECONCILING','CREATE_POSSIBLY_SENT')"
)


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

    def fenced(
        self, task: sqlite3.Row, bound: BoundCall, *, exclude_inv: str = ""
    ) -> bool:
        scope = {r["resource_id"] for r in bound.invocation["bindings"]}
        peers = self.store.rows(
            "SELECT a.inv " + _ACTIVE_CALLS + " AND a.inv!=?",
            (task["body"], exclude_inv),
        )
        if {row["inv"] for row in peers} != bound.peers:
            return True
        pending = self.store.rows(
            "SELECT a.eid,o.payload FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) "
            "LEFT JOIN execution_revisions e ON e.eid=a.eid AND e.revision=a.latest "
            "WHERE t.body=? AND a.inv!=? AND (a.state IN ('RECONCILING','CREATE_POSSIBLY_SENT') "
            "OR (a.state IN ('DISPATCHED','VERIFY') AND (o.frozen=1 OR a.view='UNKNOWN' "
            "OR json_extract(CAST(e.payload AS TEXT),'$.cancel.state') IN ('ACCEPTED','COMPLETED') "
            "OR json_extract(CAST(e.payload AS TEXT),'$.state')='STOPPING') AND a.view!='QUARANTINED') "
            "OR (a.view='QUARANTINED' AND NOT EXISTS (SELECT 1 FROM resource_fences f WHERE f.cause_type='EXECUTION' AND f.cause=a.eid)))",
            (task["body"], exclude_inv),
        )
        for row in pending:
            held = {b["resource_id"] for b in json.loads(row["payload"])["bindings"]}
            if scope & held:
                return True
            for observed in self.store.rows(
                "SELECT payload FROM execution_revisions WHERE eid=?", (row["eid"],)
            ):
                record = json.loads(observed["payload"])
                held.update(lease["resource_id"] for lease in record["leases"])
                held.update(record.get("result", {}).get("acquired_resources", []))
            if scope & held:
                return True
        for b in bound.invocation["bindings"]:
            if self.store.one(
                "SELECT 1 FROM resource_fences WHERE body=? AND (rid=? OR cause_type IN ('BASELINE_EVENT','UNKNOWN_BODY'))",
                (task["body"], b["resource_id"]),
            ):
                return True
        return False

    def retry_requires_review(
        self, task: sqlite3.Row, node: PlanNode, *, budgeted: bool = False
    ) -> bool:
        last = self.store.one(
            "SELECT a.inv,a.state,o.frozen,b.id FROM attempts a JOIN outbox o USING(inv) JOIN briefs b USING(inv) "
            "WHERE a.task=? AND a.rev=? AND a.node=? ORDER BY a.number DESC LIMIT 1",
            (task["task"], task["rev"], node.id),
        )
        if last is None or last["state"] != "BLOCKED" or not last["frozen"]:
            return False
        # Receipts can arrive first. Once a brief was sent, retain the hold until
        # its event identifies whether this phase or only its resources were affected.
        scope = (task["task"], last["inv"], task["body"])
        causes = """
            WITH causes AS (
                SELECT json_extract(CAST(payload AS TEXT), '$.cause') AS uid
                FROM task_events WHERE task=? AND kind='interrupt_fence'
                AND json_extract(CAST(payload AS TEXT), '$.invocation_id')=?
            )
            SELECT 1 FROM causes JOIN inbox i USING(uid)
            WHERE json_extract(CAST(i.payload AS TEXT), '$.scope.body_id')=?
        """
        unpaired_receipt = self.store.one(
            causes
            + """
            AND i.kind='protection'
            AND EXISTS(SELECT 1 FROM brief_deliveries d WHERE d.inv=?
                       AND json_type(CAST(d.message AS TEXT), '$.operation') IS NULL)
            AND NOT EXISTS(SELECT 1 FROM inbox m WHERE m.kind='interrupt' AND m.task=i.task
                AND m.uid=json_extract(CAST(i.payload AS TEXT), '$.event_ref')
                AND coalesce(json_extract(CAST(m.payload AS TEXT), '$.protection_ref'),i.uid)=i.uid)
            LIMIT 1""",
            (*scope, last["inv"]),
        )
        if unpaired_receipt:
            return True
        # Only the budget reviewer may advance a phase with a processed clause failure.
        return (
            self.store.one(
                causes
                + """
            AND i.kind='interrupt' AND json_extract(CAST(i.payload AS TEXT), '$.interrupt.disposition')='CANCEL_AFFECTED'
            AND EXISTS(SELECT 1 FROM json_each(CAST(i.payload AS TEXT), '$.detection.phase_contexts') c
                       WHERE json_extract(c.value, '$.brief_id')=? AND json_extract(c.value, '$.task_id')=?)
            AND NOT (? AND i.processed=1 AND EXISTS(SELECT 1 FROM rearm_failures f
                     WHERE f.inv=? AND f.event=i.uid AND f.publisher=i.producer))
            LIMIT 1""",
                (*scope, last["id"], task["task"], budgeted, last["inv"]),
            )
            is not None
        )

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
                "SELECT 1 FROM tasks t JOIN nodes n USING(task,rev) WHERE t.task=? AND t.rev=? "
                "AND n.node=? AND t.state='ACTIVE' AND n.state='READY' "
                "AND NOT EXISTS(SELECT 1 FROM node_fences f WHERE (f.task,f.rev,f.node)=(n.task,n.rev,n.node))",
                args,
            )
            if current is None or self.retry_requires_review(task, node):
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
            inv = self.freeze(tx, task, node, bound)
            if authorize and not authorize(tx, inv, bound.clauses):
                tx.db.rollback()
                return False
            self.cut("before_attempt_commit")
        self.cut("after_attempt_commit")
        return True

    def freeze(
        self, tx: Tx, task: sqlite3.Row, node: PlanNode, bound: BoundCall
    ) -> Document:
        """Write one validated attempt and its outbox pair in the caller's transaction."""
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
        self.resolver.registry.contracts.validate(
            "./schemas/invocation.schema.json", inv
        )
        brief = self.briefs.freeze(tx, inv, bound.clauses)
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
        return inv

    def send(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload,n.definition FROM attempts a JOIN outbox o USING(inv) "
            "JOIN nodes n USING(task,rev,node) JOIN briefs b USING(inv) WHERE a.state='FROZEN' AND o.frozen=0 AND NOT EXISTS(SELECT 1 FROM node_fences nf WHERE (nf.task,nf.rev,nf.node)=(a.task,a.rev,a.node)) AND (b.state='FROZEN' OR b.due<=?) AND NOT EXISTS (SELECT 1 FROM resource_fences f, json_each(CAST(o.payload AS TEXT),'$.bindings') bind WHERE f.body=json_extract(CAST(o.payload AS TEXT),'$.body_ref.body_id') AND (f.cause_type IN ('BASELINE_EVENT','UNKNOWN_BODY') OR f.rid=json_extract(bind.value,'$.resource_id'))) ORDER BY a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        inv = json.loads(a["payload"])
        deadline = Stamp(**inv["start_deadline"])
        send_create = self.client.prepare_create(
            a["payload"], key=inv["idempotency_key"]
        )
        lease = self.briefs.deliver(a)
        self.cut("after_brief_push")
        if lease is not None and not definitely_before(
            self.clock.now(), lease, self.clock
        ):
            lease = self.briefs.deliver(a)
        task = self.store.one("SELECT * FROM tasks WHERE task=?", (a["task"],))
        assert task is not None
        node = PlanNode.from_dict(json.loads(a["definition"]))
        bound = self.resolve(task, node)
        # The writer transaction orders the handoff with cancellation on every connection.
        with self.store.transaction() as tx:
            if not self._send_allowed(task, a, inv, bound, lease):
                self._withdraw(tx, a)
                return True
            tx.db.execute(
                "UPDATE attempts SET state='CREATE_POSSIBLY_SENT' WHERE inv=?",
                (a["inv"],),
            )
            tx.event(a["task"], "create_send", inv)
        self.cut("after_send_intent")
        if not definitely_before(self.clock.now(), deadline, self.clock):
            with self.store.transaction() as tx:
                self._withdraw(tx, a, after_handoff=True)
            return True
        if lease is not None and not definitely_before(
            self.clock.now(), lease, self.clock
        ):
            try:
                lease = self.briefs.deliver(a)
            except OSError:
                # The local writer still knows this create never reached transport.
                with self.store.transaction() as tx:
                    self._withdraw(tx, a, after_handoff=True)
                raise
            bound = self.resolve(task, node, exclude_inv=a["inv"])
            with self.store.transaction() as tx:
                if not self._send_allowed(
                    task, a, inv, bound, lease, after_handoff=True
                ):
                    self._withdraw(tx, a, after_handoff=True)
                    return True
        now = self.clock.now()
        if lease is None or not (
            definitely_before(now, lease, self.clock)
            and definitely_before(now, deadline, self.clock)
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
            self.cut("before_admission_commit")
        return True

    def _send_allowed(
        self,
        task: sqlite3.Row,
        a: sqlite3.Row,
        inv: Document,
        bound: BoundCall | GapReport,
        lease: Stamp | None,
        *,
        after_handoff: bool = False,
    ) -> bool:
        current = self.store.one(
            "SELECT 1 FROM tasks t JOIN attempts a USING(task,rev) JOIN outbox o USING(inv) "
            "WHERE a.inv=? AND t.state='ACTIVE' AND o.frozen=0 AND a.state=? "
            "AND NOT EXISTS(SELECT 1 FROM node_fences f WHERE (f.task,f.rev,f.node)=(a.task,a.rev,a.node))",
            (a["inv"], "CREATE_POSSIBLY_SENT" if after_handoff else "FROZEN"),
        )
        return (
            current is not None
            and task["rev"] == a["rev"]
            and task["state"] == "ACTIVE"
            and isinstance(bound, BoundCall)
            and not self.fenced(
                task, bound, exclude_inv=a["inv"] if after_handoff else ""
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
                    Stamp(**e["observed_at"]),
                    self.resolver.age_ms * 1_000_000,
                    self.clock,
                )
                for e in inv["targets"] + inv["forbidden_targets"]
            )
            and lease is not None
            and bool(definitely_before(self.clock.now(), lease, self.clock))
            and bool(
                definitely_before(
                    self.clock.now(), Stamp(**inv["start_deadline"]), self.clock
                )
            )
        )

    def _withdraw(self, tx: Tx, a: sqlite3.Row, *, after_handoff: bool = False) -> None:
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
