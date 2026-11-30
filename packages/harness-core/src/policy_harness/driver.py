from __future__ import annotations

import json
import sqlite3
from concurrent.futures import Future
from dataclasses import asdict

from .budgets import Budgets, DeploymentPolicy
from .canonical import jcs_bytes
from .context import Measurement
from .contracts.errors import LocalContractError
from .contracts.operations import Correlation, Valid
from .evidence import S0AuthorityReader, historical_join, live_brief_evidence
from .executor import Executor
from .inbox import Inbox
from .model import Document, GapReport
from .plan import PlanGraph, Planner, PlanNode, Snapshot
from .reconcile import Reconciler
from .recovery import Recovery
from .store.sqlite import Tx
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

        with self.store.transaction() as tx:
            tx.db.execute(
                "UPDATE resource_fences SET due=0 WHERE cause_type='PROTECTION'"
            )
            tx.db.execute("DELETE FROM resume_checks")
            tx.db.execute(
                "INSERT INTO resume_checks SELECT inv FROM attempts WHERE state IN ('CREATE_POSSIBLY_SENT','RECONCILING','DISPATCHED')"
            )
            tx.db.execute(
                "UPDATE attempts SET state='RECONCILING',view='RECONCILING',poll_at=0 WHERE inv IN (SELECT inv FROM resume_checks)"
            )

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
            fenced = {
                f[0]
                for f in self.store.rows(
                    "SELECT node FROM node_fences WHERE task=? AND rev=?",
                    (t["task"], t["rev"]),
                )
            }
            done = {r["node"] for r in nodes if r["state"] == "SUCCESS"} - fenced
            for r in nodes:
                n = PlanNode.from_dict(json.loads(r["definition"]))
                if n.id in fenced:
                    continue
                if (
                    r["state"] == "BLOCKED"
                    and r["gap"]
                    and json.loads(r["gap"])["status"] == "CONDITIONAL"
                ):
                    if isinstance(self.executor.resolve(t, n), GapReport):
                        continue
                    with self.store.transaction() as tx:
                        tx.db.execute(
                            "UPDATE nodes SET state='READY',gap=NULL WHERE task=? AND rev=? AND node=?",
                            (t["task"], t["rev"], n.id),
                        )
                    return True
                if r["state"] == "REOBSERVE":
                    evidence = self.executor.world.measure(
                        t["task"], t["rev"], "core/retry_permitted@1", n.params
                    )
                    if (
                        not evidence.usable(self.clock, self.verifier.age_ms)
                        or evidence.value != "TRUE"
                    ):
                        continue
                    with self.store.transaction() as tx:
                        tx.db.execute(
                            "UPDATE nodes SET state='READY' WHERE task=? AND rev=? AND node=? AND state='REOBSERVE'",
                            (t["task"], t["rev"], n.id),
                        )
                        tx.event(
                            t["task"],
                            "reobserved",
                            {"node": n.id, "evidence": evidence.id},
                        )
                    return True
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
                if tx.apply_execution(a, result):
                    execution = result.value
                    if "result" in execution:
                        tx.db.execute(
                            "UPDATE attempts SET state='VERIFY',poll_at=0 WHERE inv=?",
                            (a["inv"],),
                        )
                        tx.db.execute(
                            "DELETE FROM resume_checks WHERE inv=?", (a["inv"],)
                        )
                    elif live_brief_evidence(
                        inv, execution, self.clock, self.verifier.age_ms
                    ):
                        tx.db.execute(
                            "DELETE FROM resume_checks WHERE inv=?", (a["inv"],)
                        )
                    else:
                        tx.db.execute(
                            "INSERT OR IGNORE INTO resume_checks VALUES(?)", (a["inv"],)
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
            "JOIN graphs g ON g.task=a.task AND g.rev=a.rev WHERE a.state='VERIFY' AND (t.rev!=a.rev OR t.state!='ACTIVE' OR o.frozen=1 OR NOT EXISTS(SELECT 1 FROM node_fences f WHERE (f.task,f.rev,f.node)=(a.task,a.rev,a.node))) AND a.poll_at<=? "
            "ORDER BY a.rowid LIMIT 1",
            (self.clock.now().t,),
        )
        if a is None:
            return False
        execution = self.store.execution(a)
        assert execution is not None
        inv = json.loads(a["payload"])
        row = self.store.one(
            "SELECT card,closure FROM card_pins WHERE digest=?",
            (inv["capability_ref"]["schema_digest"],),
        )
        if row is None:
            raise RuntimeError("attempt lost its frozen capability")
        registry = self.executor.resolver.registry
        pinned = json.loads(row["card"])
        try:
            registry.validate_payload(
                pinned["result_schema"],
                execution["result"].get("outputs", {}),
                json.loads(row["closure"]),
            )
            outputs_valid = True
        except LocalContractError:
            outputs_valid = False
        settled = self.recovery.inspect(a, execution)
        joined = (
            outputs_valid and settled and historical_join(execution, self.authority)
        )
        node = PlanNode.from_dict(json.loads(a["definition"]))
        current = (
            a["current_rev"] == a["rev"]
            and a["task_state"] == "ACTIVE"
            and not a["frozen"]
        )
        measured = self._measure(a, node.effect, node.params)
        goal = json.loads(a["intent"])
        goal_measurements = None
        if node.id == a["terminal"] and all(
            v == "TRUE"
            for v in self.verifier.checks(
                a["admission"], execution, joined, current, *measured
            ).values()
        ):
            goal_measurements = self._measure(a, goal["predicate"], goal)

        # Measurements may have delivered an interrupt. Publish checks and
        # advance progress under one fresh guard, with no port calls inside.
        with self.store.transaction() as tx:
            guard = self.store.one(
                "SELECT a.latest,a.state AS attempt_state,n.state AS node_state,t.rev,t.state AS task_state,o.frozen,"
                "EXISTS(SELECT 1 FROM node_fences f WHERE (f.task,f.rev,f.node)=(a.task,a.rev,a.node)) AS fenced "
                "FROM attempts a JOIN outbox o USING(inv) JOIN nodes n USING(task,rev,node) JOIN tasks t USING(task) "
                "WHERE a.inv=?",
                (a["inv"],),
            )
            assert guard is not None
            if guard["attempt_state"] != "VERIFY" or guard["latest"] != a["latest"]:
                return True
            current = (
                current
                and guard["rev"] == a["rev"]
                and guard["task_state"] == "ACTIVE"
                and guard["node_state"] == "WAIT"
                and not guard["frozen"]
            )
            if current and guard["fenced"]:
                return True
            verdict = self._verification(
                tx,
                a,
                execution,
                joined,
                current,
                node.effect,
                "EXECUTION",
                a["eid"],
                measured,
            )
            if verdict == "SUCCESS" and goal_measurements is not None:
                verdict = self._verification(
                    tx,
                    a,
                    execution,
                    joined,
                    current,
                    goal["predicate"],
                    "TASK_REVISION",
                    a["task"],
                    goal_measurements,
                )
            elif verdict == "SUCCESS" and node.id == a["terminal"]:
                # Reobserve before committing a task whose goal was never measured.
                verdict = "UNKNOWN"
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
        self.executor.cut("before_phase_end")
        self.executor.briefs.deliver(a, "END")
        return True

    def _measure(
        self, a: sqlite3.Row, predicate: str, params: Document
    ) -> tuple[Measurement, Measurement]:
        world = self.executor.world
        return (
            world.measure(a["task"], a["rev"], predicate, params),
            world.measure(a["task"], a["rev"], "core/intent_matches@1", params),
        )

    def _verification(
        self,
        tx: Tx,
        a: sqlite3.Row,
        execution: Document | None,
        joined: bool,
        current: bool,
        predicate: str,
        kind: str,
        subject: str,
        measurements: tuple[Measurement, Measurement],
    ) -> str:
        effect, intent = measurements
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

    def reevaluate(self) -> bool:
        for row in self.store.rows(
            "SELECT f.*,n.definition FROM node_fences f JOIN nodes n USING(task,rev,node) JOIN tasks t USING(task) "
            "WHERE disposition='REEVALUATE' AND t.rev=f.rev AND t.state='ACTIVE'"
        ):
            node = PlanNode.from_dict(json.loads(row["definition"]))
            signal = self.executor.world.measure(
                row["task"], row["rev"], "core/reevaluate@1", node.params
            )
            if (
                signal.usable(self.clock, self.verifier.age_ms)
                and signal.value == "TRUE"
            ):
                with self.store.transaction() as tx:
                    tx.db.execute(
                        "DELETE FROM node_fences WHERE task=? AND rev=? AND node=? AND event=?",
                        (row["task"], row["rev"], row["node"], row["event"]),
                    )
                    tx.event(
                        row["task"],
                        "reevaluated",
                        {"node": row["node"], "observation": signal.id},
                    )
                return True
        return False

    def rejected(self) -> bool:
        a = self.store.one(
            "SELECT a.*,n.definition FROM attempts a JOIN nodes n USING(task,rev,node) WHERE a.state='REJECTED' LIMIT 1"
        )
        if a is None:
            return False
        node = PlanNode.from_dict(json.loads(a["definition"]))
        measured = self._measure(a, node.effect, node.params)
        with self.store.transaction() as tx:
            self._verification(
                tx, a, None, False, False, node.effect, "INVOCATION", a["inv"], measured
            )
            tx.db.execute("UPDATE attempts SET state='CLOSED' WHERE inv=?", (a["inv"],))
            tx.db.execute(
                "UPDATE nodes SET state='FAILED' WHERE task=? AND rev=? AND node=?",
                (a["task"], a["rev"], a["node"]),
            )
            tx.db.execute(
                "UPDATE tasks SET state='FAILED' WHERE task=? AND rev=? AND state='ACTIVE'",
                (a["task"], a["rev"]),
            )
        self.executor.briefs.deliver(a, "END")
        return True

    def step(self) -> bool:
        return (
            (self.inbox is not None and self.inbox.step())
            or self.executor.briefs.revoke_frozen()
            or self.reconciler.cancel()
            or self.recovery.step()
            or (self.inbox is not None and self.inbox.complete_gap(self.recovery))
            or self.reconciler.step()
            or self.rejected()
            or self.poll()
            or self.recovery.protections()
            or self.executor.briefs.tick()
            or self.executor.send()
            or self.plan()
            or self.verify()
            or self.reevaluate()
            or self.budgets.step()
            or self.graph()
        )

    def run_until_idle(self, max_steps: int = 1000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return
        raise RuntimeError("driver did not become idle")
