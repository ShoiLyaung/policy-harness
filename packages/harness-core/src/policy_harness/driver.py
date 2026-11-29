from __future__ import annotations

import json
import sqlite3
from concurrent.futures import Future
from dataclasses import asdict

from .budgets import Budgets, DeploymentPolicy
from .canonical import jcs_bytes
from .contracts.operations import Correlation, Valid
from .evidence import S0AuthorityReader, historical_join
from .executor import Executor
from .inbox import Inbox
from .model import Document
from .plan import PlanGraph, Planner, PlanNode, Snapshot
from .reconcile import Reconciler
from .recovery import Recovery
from .verifier import Verifier


class Driver:
    def __init__(
        self,
        executor: Executor,
        planner: Planner,
        authority: S0AuthorityReader,
        poll_ns: int = 10_000_000,
    ) -> None:
        self.executor, self.planner, self.authority = executor, planner, authority
        self.store, self.clock = executor.store, executor.clock
        self.verifier = Verifier(self.clock)
        self.poll_ns = poll_ns
        self.reconciler = Reconciler(executor, poll_ns)
        self.recovery = Recovery(executor, authority)
        self.budgets = Budgets(
            executor, self.recovery, DeploymentPolicy({}, {}, lambda ref: None)
        )
        self.inbox: Inbox | None = None
        self.tickets: dict[tuple[str, int], Future[PlanGraph]] = {}

    def plan(self) -> bool:
        for key, ticket in tuple(self.tickets.items()):
            graph = self.planner.poll(ticket)
            if graph is None:
                continue
            del self.tickets[key]
            with self.store.transaction() as tx:
                current = self.store.one(
                    "SELECT 1 FROM tasks WHERE task=? AND rev=? AND state='PLANNING'",
                    key,
                )
                if current:
                    tx.db.execute(
                        "INSERT INTO graphs VALUES(?,?,?)", (*key, graph.terminal)
                    )
                    tx.db.executemany(
                        "INSERT INTO nodes VALUES(?,?,?,?,'READY',NULL)",
                        [(*key, n.id, jcs_bytes(asdict(n))) for n in graph.nodes],
                    )
                    tx.db.execute(
                        "UPDATE tasks SET state='ACTIVE' WHERE task=?", (key[0],)
                    )
                else:
                    tx.event(key[0], "stale_plan", {"revision": key[1]})
            return True
        for t in self.store.rows(
            "SELECT * FROM tasks WHERE state='PLANNING' ORDER BY rowid"
        ):
            key = (t["task"], t["rev"])
            if key not in self.tickets:
                self.tickets[key] = self.planner.request(
                    Snapshot(*key, json.loads(t["intent"]))
                )
                return True
        return False

    def graph(self) -> bool:
        for t in self.store.rows(
            "SELECT * FROM tasks WHERE state='ACTIVE' ORDER BY rowid"
        ):
            nodes = self.store.rows(
                "SELECT * FROM nodes WHERE task=? AND rev=? ORDER BY rowid",
                (t["task"], t["rev"]),
            )
            done = {r["node"] for r in nodes if r["state"] == "SUCCESS"}
            for r in nodes:
                n = PlanNode(**json.loads(r["definition"]))
                if (
                    r["state"] != "READY"
                    or not set(n.depends) <= done
                    or (n.one_of and not done.intersection(n.one_of))
                ):
                    continue
                if not n.capability:
                    if not self.recovery.settled(t["task"], t["rev"] - 1):
                        continue
                    with self.store.transaction() as tx:
                        tx.db.execute(
                            "UPDATE nodes SET state='SUCCESS' WHERE task=? AND rev=? AND node=?",
                            (t["task"], t["rev"], n.id),
                        )
                        tx.event(
                            t["task"],
                            "reconciled",
                            {"revision": t["rev"], "node": n.id},
                        )
                    return True
                if n.condition:
                    fact = self.executor.world.measure(
                        t["task"], t["rev"], n.condition, n.params
                    )
                    if (
                        not fact.usable(self.clock, self.verifier.age_ms)
                        or fact.value != "TRUE"
                    ):
                        continue
                    siblings = {
                        other
                        for join in nodes
                        for choices in [json.loads(join["definition"])["one_of"]]
                        if n.id in choices
                        for other in choices
                        if other != n.id
                    }
                    with self.store.transaction() as tx:
                        tx.db.executemany(
                            "UPDATE nodes SET state='SKIPPED' WHERE task=? AND rev=? AND node=? AND state='READY'",
                            [(t["task"], t["rev"], sib) for sib in siblings],
                        )
                if self.executor.prepare(t, n):
                    return True
        return False

    def poll(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) "
            "WHERE a.state='DISPATCHED' AND a.poll_at<=? ORDER BY a.poll_at,a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        inv = json.loads(a["payload"])
        result = self.executor.client.execution(
            a["eid"], expected=Correlation(invocation_id=a["inv"], **inv["body_ref"])
        )
        with self.store.transaction() as tx:
            tx.db.execute(
                "UPDATE attempts SET poll_at=? WHERE inv=?",
                (self.clock.now().t + self.poll_ns, a["inv"]),
            )
            if isinstance(result, Valid):
                if tx.apply_execution(a, result) and "result" in result.value:
                    tx.db.execute(
                        "UPDATE attempts SET state='VERIFY' WHERE inv=?", (a["inv"],)
                    )
            else:
                tx.db.execute(
                    "UPDATE attempts SET view='UNKNOWN' WHERE inv=?", (a["inv"],)
                )
        self.executor.cut("after_execution_ingest")
        return True

    def verify(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload,o.frozen,n.definition,t.rev AS current_rev,t.state AS task_state,t.intent,g.terminal "
            "FROM attempts a JOIN outbox o USING(inv) JOIN nodes n USING(task,rev,node) JOIN tasks t ON t.task=a.task "
            "JOIN graphs g ON g.task=a.task AND g.rev=a.rev WHERE a.state='VERIFY' AND a.poll_at<=? "
            "ORDER BY a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        execution = self.store.execution(a)
        assert execution is not None
        inv = json.loads(a["payload"])
        pinned = self.executor.resolver.registry.pinned(
            inv["capability_ref"]["schema_digest"]
        )
        self.executor.resolver.registry.contracts.compile(
            pinned["result_schema"]
        ).validate(execution["result"].get("outputs", {}))
        settled = self.recovery.inspect(a, execution)
        joined = settled and historical_join(execution, self.authority)
        node = PlanNode(**json.loads(a["definition"]))
        current = (
            a["current_rev"] == a["rev"]
            and a["task_state"] == "ACTIVE"
            and not a["frozen"]
        )
        verdict = self._verification(
            a,
            execution,
            joined,
            current,
            node.effect,
            "EXECUTION",
            a["eid"],
            node.params,
        )
        if verdict == "SUCCESS" and node.id == a["terminal"]:
            intent = json.loads(a["intent"])
            verdict = self._verification(
                a,
                execution,
                joined,
                current,
                intent["predicate"],
                "TASK_REVISION",
                a["task"],
                intent,
            )
        with self.store.transaction() as tx:
            guard = self.store.one(
                "SELECT 1 FROM tasks WHERE task=? AND rev=? AND state='ACTIVE'",
                (a["task"], a["rev"]),
            )
            current = current and guard is not None
            if verdict != "UNKNOWN" or not current:
                tx.db.execute(
                    "UPDATE attempts SET state='CLOSED' WHERE inv=?", (a["inv"],)
                )
                if current:
                    tx.db.execute(
                        "UPDATE nodes SET state=? WHERE task=? AND rev=? AND node=?",
                        (verdict, a["task"], a["rev"], node.id),
                    )
                    if node.id == a["terminal"] or verdict == "FAILED":
                        tx.db.execute(
                            "UPDATE tasks SET state=? WHERE task=? AND rev=?",
                            (verdict, a["task"], a["rev"]),
                        )
            else:
                tx.db.execute(
                    "UPDATE attempts SET poll_at=? WHERE inv=?",
                    (self.clock.now().t + self.poll_ns, a["inv"]),
                )
        self.executor.briefs.deliver(a, "END")
        return True

    def _verification(
        self,
        a: sqlite3.Row,
        execution: Document | None,
        joined: bool,
        current: bool,
        predicate: str,
        kind: str,
        subject: str,
        params: Document,
    ) -> str:
        effect = self.executor.world.measure(a["task"], a["rev"], predicate, params)
        intent = self.executor.world.measure(
            a["task"], a["rev"], "core/intent_matches@1", params
        )
        with self.store.transaction() as tx:
            previous = self.store.one(
                "SELECT id FROM verifications WHERE task=? AND rev=? AND subject=? ORDER BY rowid DESC",
                (a["task"], a["rev"], subject),
            )
            v = self.verifier.evaluate(
                vid=tx.new("verify"),
                subject={"kind": kind, "id": subject},
                task=a["task"],
                revision=a["rev"],
                current=current,
                admission=a["admission"],
                execution=execution,
                joined=joined,
                predicate=predicate,
                effect=effect,
                intent=intent,
                supersedes=previous[0] if previous else None,
            )
            self.executor.resolver.registry.contracts.validate(
                "./schemas/verification.schema.json", v
            )
            tx.db.execute(
                "INSERT INTO verifications VALUES(?,?,?,?,?)",
                (v["verification_id"], a["task"], a["rev"], subject, jcs_bytes(v)),
            )
            for m in (effect, intent):
                tx.db.execute(
                    "INSERT OR IGNORE INTO observations VALUES(?,?,?,?)",
                    (a["task"], a["rev"], m.id, jcs_bytes(asdict(m))),
                )
            tx.event(a["task"], "verification", v)
        return str(v["verdict"])

    def rejected(self) -> bool:
        a = self.store.one(
            "SELECT a.*,n.definition FROM attempts a JOIN nodes n USING(task,rev,node) WHERE a.state='REJECTED' LIMIT 1"
        )
        if a is None:
            return False
        node = PlanNode(**json.loads(a["definition"]))
        self._verification(
            a, None, False, False, node.effect, "INVOCATION", a["inv"], node.params
        )
        with self.store.transaction() as tx:
            tx.db.execute("UPDATE attempts SET state='CLOSED' WHERE inv=?", (a["inv"],))
            tx.db.execute(
                "UPDATE nodes SET state='FAILED' WHERE task=? AND rev=? AND node=?",
                (a["task"], a["rev"], a["node"]),
            )
        self.executor.briefs.deliver(a, "END")
        return True

    def step(self) -> bool:
        return (
            (self.inbox is not None and self.inbox.step())
            or self.executor.briefs.revoke_frozen()
            or self.recovery.step()
            or (self.inbox is not None and self.inbox.complete_gap(self.recovery))
            or self.reconciler.step()
            or self.reconciler.cancel()
            or self.rejected()
            or self.poll()
            or self.executor.briefs.tick()
            or self.executor.send()
            or self.plan()
            or self.verify()
            or self.budgets.step()
            or self.graph()
        )

    def run_until_idle(self, max_steps: int = 1000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return
        raise RuntimeError("driver did not become idle")
