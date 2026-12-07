from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import asdict

from .binding import validate_payload
from .cancel import Cancellation
from .canonical import jcs_bytes
from .context import Measurement
from .contracts.errors import LocalContractError
from .contracts.operations import Correlation, Valid
from .evidence import CoreEvidence, qualified_live_read
from .executor import Executor
from .kernel import (
    CancelSettlement,
    HistoryMatches,
    Inspect,
    Kernel,
    LaneSpec,
    ProgressPolicy,
    Services,
    Settled,
    lane,
)
from .model import Document, GapReport
from .plan import PlanGraph, PlanNode, Snapshot, SnapshotBuilder
from .ports import Candidate, LiveRead, NodeBlocked, ReviewHold
from .store.sqlite import Tx
from .verifier import Verifier


def _advance_progress(tx: Tx, attempt: sqlite3.Row, verdict: str) -> None:
    task, revision, node = attempt["task"], attempt["rev"], attempt["node"]
    tx.db.execute(
        "UPDATE nodes SET state=? WHERE task=? AND rev=? AND node=?",
        (verdict, task, revision, node),
    )
    if verdict == "FAILED" or node == attempt["terminal"]:
        tx.db.execute(
            "UPDATE tasks SET state=? WHERE task=? AND rev=? AND state='ACTIVE'",
            (verdict, task, revision),
        )


class Driver:
    def __init__(
        self,
        services: Services,
        executor: Executor,
        kernel: Kernel | Callable[[tuple[LaneSpec, ...]], Kernel],
    ) -> None:
        self.services = services
        self.executor, self.planner = executor, services.ports.planner
        self.store, self.clock = services.store, services.clock
        self.verifier = Verifier(self.clock, services.config.age_ms)
        self.build_snapshot = services.bindings.get(SnapshotBuilder, Snapshot)
        self.advance_progress = services.bindings.get(ProgressPolicy, _advance_progress)
        self.poll_ns = services.config.poll_ns
        self.pending: dict[tuple[str, int], Future[PlanGraph]] = {}
        evidence = CoreEvidence(self.store, services.ports, services.config.age_ms)
        self.inspect = services.bindings.get(Inspect, evidence.inspect)
        self.settled = services.bindings.get(Settled, evidence.settled)
        self.history_matches = services.bindings.get(
            HistoryMatches, evidence.history_matches
        )
        self.stops = Cancellation(services)
        self.finalize = services.bindings.get(CancelSettlement, self.stops.finalize)
        self.kernel = kernel if isinstance(kernel, Kernel) else kernel(self.lanes())

    def lanes(self) -> tuple[LaneSpec, ...]:
        return (
            LaneSpec(
                "core.initial_cancel",
                "pre",
                30,
                lambda t: t.has("after_control") and self.stops.step("send"),
            ),
            lane(
                "core.send_cancel",
                50,
                lambda: self.stops.step("send"),
                "pre",
            ),
            lane("core.cancel_read", 100, lambda: self.stops.step("read")),
            lane(
                "core.quarantined_cancel",
                131,
                lambda: self.stops.step("quarantined_read"),
            ),
            lane("core.finalize_cancel", 180, self.finalize),
            lane("core.rejected", 140, lambda: self.rejected()),
            lane("core.poll", 150, lambda: self.poll()),
            lane("core.send", 190, self.executor.send),
            lane("core.plan", 200, lambda: self.plan()),
            lane("core.verify", 210, lambda: self.verify()),
            lane("core.graph", 240, lambda: self.graph()),
        )

    def plan(self) -> bool:
        for key, ticket in tuple(self.pending.items()):
            graph = self.planner.poll(ticket)
            if graph is None:
                continue
            del self.pending[key]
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
            if key not in self.pending:
                self.pending[key] = self.planner.request(
                    self.build_snapshot(*key, json.loads(t["intent"]))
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
                r["node"]
                for r in nodes
                if self.store.ask(NodeBlocked, (t["task"], t["rev"], r["node"]))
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
                        if tx.ask(ReviewHold, Candidate(t, n)):
                            continue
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
                    if not self.settled(t["task"], t["rev"] - 1):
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
                "UPDATE attempts SET poll_at=? WHERE inv=? AND state='DISPATCHED'",
                (self.clock.now().t + self.poll_ns, a["inv"]),
            )
            if isinstance(result, Valid):
                if tx.apply_execution(a, result):
                    execution = result.value
                    if "result" in execution:
                        tx.db.execute(
                            "UPDATE attempts SET state='VERIFY',poll_at=0 WHERE inv=? AND state='DISPATCHED'",
                            (a["inv"],),
                        )
                        tx.db.execute(
                            "DELETE FROM resume_checks WHERE inv=?", (a["inv"],)
                        )
                    else:
                        qualified = qualified_live_read(
                            inv, execution, self.clock, self.verifier.age_ms
                        )
                        if qualified:
                            tx.db.execute(
                                "DELETE FROM resume_checks WHERE inv=?", (a["inv"],)
                            )
                        else:
                            tx.db.execute(
                                "INSERT OR IGNORE INTO resume_checks VALUES(?)",
                                (a["inv"],),
                            )
                        tx.emit(
                            LiveRead(
                                a,
                                inv,
                                dict(execution),
                                qualified,
                                self.clock,
                                self.verifier.age_ms,
                            )
                        )
            else:
                tx.db.execute(
                    "UPDATE attempts SET view='UNKNOWN' WHERE inv=? AND state='DISPATCHED' AND view!='QUARANTINED'",
                    (a["inv"],),
                )
        self.executor.cut("after_execution_ingest")
        return True

    def verification_candidate(self, state: str) -> sqlite3.Row | None:
        with self.store.snapshot() as view:
            candidates = view.rows(
                "SELECT a.*,o.payload,o.frozen,n.definition,t.rev AS current_rev,t.state AS task_state,t.intent,g.terminal "
                "FROM attempts a JOIN outbox o USING(inv) JOIN nodes n USING(task,rev,node) JOIN tasks t ON t.task=a.task "
                "JOIN graphs g ON g.task=a.task AND g.rev=a.rev WHERE a.state=? AND a.poll_at<=? "
                "ORDER BY a.rowid",
                (state, self.clock.now().t),
            )
            return next(
                (
                    r
                    for r in candidates
                    if r["current_rev"] != r["rev"]
                    or r["task_state"] != "ACTIVE"
                    or r["frozen"]
                    or not view.ask(NodeBlocked, (r["task"], r["rev"], r["node"]))
                ),
                None,
            )

    def verify(self) -> bool:
        a = self.verification_candidate("VERIFY")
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
        pinned = json.loads(row["card"])
        try:
            validate_payload(
                pinned["result_schema"],
                execution["result"].get("outputs", {}),
                json.loads(row["closure"]),
            )
            outputs_valid = True
        except LocalContractError:
            outputs_valid = False
        settled = self.inspect(a, execution)
        joined = outputs_valid and settled and self.history_matches(execution)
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
                "SELECT a.latest,a.state AS attempt_state,n.state AS node_state,t.rev,t.state AS task_state,o.frozen "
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
            if current and tx.ask(NodeBlocked, (a["task"], a["rev"], a["node"])):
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
                    self.advance_progress(tx, a, verdict)
            else:
                tx.db.execute(
                    "UPDATE attempts SET poll_at=? WHERE inv=?",
                    (self.clock.now().t + self.poll_ns, a["inv"]),
                )
        self.executor.cut("before_phase_end")
        for hook in self.store.assembly.registrar.verification_committed:
            hook(a, verdict)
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
        self.services.ports.contracts.validate("./schemas/verification.schema.json", v)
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
        a = self.verification_candidate("REJECTED")
        if a is None:
            return False
        node = PlanNode.from_dict(json.loads(a["definition"]))
        measured = self._measure(a, node.effect, node.params)
        with self.store.transaction() as tx:
            guard = tx.one(
                "SELECT a.state AS attempt_state,n.state AS node_state,t.rev,t.state AS task_state,o.frozen "
                "FROM attempts a JOIN outbox o USING(inv) JOIN nodes n USING(task,rev,node) "
                "JOIN tasks t USING(task) WHERE a.inv=?",
                (a["inv"],),
            )
            assert guard is not None
            if guard["attempt_state"] != "REJECTED":
                return True
            current = (
                guard["rev"] == a["rev"]
                and guard["task_state"] == "ACTIVE"
                and guard["node_state"] == "WAIT"
                and not guard["frozen"]
            )
            if current and tx.ask(NodeBlocked, (a["task"], a["rev"], a["node"])):
                return True
            verdict = self._verification(
                tx,
                a,
                None,
                False,
                current,
                node.effect,
                "INVOCATION",
                a["inv"],
                measured,
            )
            if verdict != "UNKNOWN" or not current:
                tx.db.execute(
                    "UPDATE attempts SET state='CLOSED' WHERE inv=?", (a["inv"],)
                )
                if current:
                    self.advance_progress(tx, a, verdict)
            else:
                tx.db.execute(
                    "UPDATE attempts SET poll_at=? WHERE inv=?",
                    (self.clock.now().t + self.poll_ns, a["inv"]),
                )
        for hook in self.store.assembly.registrar.verification_committed:
            hook(a, verdict)
        return True

    def step(self) -> bool:
        return self.kernel.step()

    def run_until_idle(self, max_steps: int = 1000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return
        raise RuntimeError("driver did not become idle")
