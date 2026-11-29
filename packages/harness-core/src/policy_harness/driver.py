import json
import sqlite3
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import asdict

from .canonical import jcs_bytes
from .executor import Executor
from .model import Blocked, Wire, stamp
from .plan import PlanGraph, Planner, PlanNode
from .reconcile import ReadLane
from .runtime import definitely_before


class Driver:
    """Single-owner cooperative driver. Ports return bounded snapshots or pending tickets."""

    def __init__(self, executor: Executor, planner: Planner) -> None:
        self.executor = executor
        self.store = executor.store
        self.planner = planner
        with self.store.transaction():
            # Recover a live attempt even when another node blocked the graph.
            # A task-wide status carries no evidence of this phase's termination.
            self.store.db.execute("""UPDATE attempts SET state='RECOVER' WHERE state='ADMITTED' AND EXISTS
                (SELECT 1 FROM tasks t JOIN briefs b ON b.inv=attempts.inv WHERE t.id=attempts.task
                 AND t.state IN ('ACTIVE','BLOCKED') AND t.revision=attempts.rev AND b.closed=0)
                AND NOT EXISTS(SELECT 1 FROM brief_controls c WHERE c.inv=attempts.inv)""")
            self.store.db.execute("""DELETE FROM read_schedule WHERE inv IN
                (SELECT inv FROM attempts WHERE state='RECOVER')""")
            self.store.db.execute("""INSERT OR IGNORE INTO brief_controls
                SELECT a.inv,CASE WHEN a.state='WITHDRAWN' THEN 'REVOKE' ELSE 'END' END
                FROM attempts a JOIN briefs b ON b.inv=a.inv WHERE b.closed=0
                AND a.state IN ('VERIFY','CLOSED','ABSENCE_PROVEN','REJECTED','WITHDRAWN')""")
            # A legacy terminal absence could publish SUCCESS without any task
            # verification. Require a fresh observation; never fabricate the record.
            self.store.db.execute("""UPDATE nodes AS n SET state='REOBSERVE' WHERE n.state='DONE'
                AND EXISTS(SELECT 1 FROM tasks t WHERE t.id=n.task AND t.revision=n.rev AND t.state='SUCCESS'
                   AND json_extract(CAST(t.graph AS TEXT),'$.terminal')=n.node)
                AND 'ABSENCE_PROVEN'=(SELECT a.state FROM attempts a WHERE a.task=n.task AND a.rev=n.rev
                   AND a.node=n.node ORDER BY number DESC LIMIT 1)
                AND NOT EXISTS(SELECT 1 FROM verifications v WHERE v.task=n.task AND v.rev=n.rev AND v.subject=n.task
                   AND json_extract(CAST(v.doc AS TEXT),'$.subject_ref.kind')='TASK_REVISION'
                   AND json_extract(CAST(v.doc AS TEXT),'$.verdict')='SUCCESS')""")
            self.store.db.execute("""UPDATE tasks SET state='REOBSERVE' WHERE state='SUCCESS' AND EXISTS
                 (SELECT 1 FROM nodes n WHERE n.task=tasks.id AND n.rev=tasks.revision AND n.state='REOBSERVE')""")
            # Older databases kept this wait only on the task. Rebuild unfinished
            # per-node waits from the latest attempt and its authoritative proof.
            self.store.db.execute("""UPDATE nodes AS n SET state='REOBSERVE' WHERE n.state='ACTIVE'
                AND EXISTS(SELECT 1 FROM tasks t WHERE t.id=n.task AND t.revision=n.rev AND t.state IN ('ACTIVE','REOBSERVE'))
                AND 'ABSENCE_PROVEN'=(SELECT a.state FROM attempts a WHERE a.task=n.task AND a.rev=n.rev
                AND a.node=n.node ORDER BY number DESC LIMIT 1)""")
        self._retry_served = False
        self.pending: dict[tuple[str, int], Future[PlanGraph]] = {}

    def step(self) -> bool:
        db = self.store.db
        if self.executor.drain_inbox and self.executor.drain_inbox():
            return True
        pending = db.execute(
            """SELECT o.message_id,o.payload FROM control_outbox o WHERE o.delivered=0
               AND NOT EXISTS(SELECT 1 FROM brief_controls c WHERE c.inv=o.inv AND c.operation='REVOKE' AND o.operation='END')
               ORDER BY o.rowid LIMIT 1"""
        ).fetchone()
        if pending:
            self.executor.push_control(pending["message_id"], pending["payload"])
            return True
        control = db.execute(
            "SELECT a.*,c.operation FROM brief_controls c JOIN attempts a ON a.inv=c.inv ORDER BY c.rowid LIMIT 1"
        ).fetchone()
        if control:
            self.executor.delivery(control, control["operation"])
            return True
        if self._reconcile_step(ReadLane.INITIAL):
            return True
        if self._deadline_step():
            return True
        if self._refresh_step() or self._reconcile_step(ReadLane.POLL):
            return True
        if self._retry_served:
            # A retry consumes this lane's quantum. Fresh isolation and ledger
            # work still run first, then give ready lower lanes one turn.
            self._retry_served = False
            if self._lower_step():
                return True
        if self._reconcile_step(ReadLane.BACKOFF):
            self._retry_served = True
            return True
        return self._lower_step()

    def _refresh_step(self) -> bool:
        db = self.store.db
        due = db.execute(
            """SELECT a.* FROM attempts a JOIN briefs b ON b.inv=a.inv JOIN tasks t ON t.id=a.task
              WHERE b.closed=0 AND NOT EXISTS(SELECT 1 FROM control_outbox WHERE delivered=0) AND NOT EXISTS(SELECT 1 FROM pending_execution_reads p WHERE p.inv=a.inv) AND b.due<=? AND a.state='ADMITTED' AND t.revision=a.rev AND t.state IN ('ACTIVE','BLOCKED')
              ORDER BY b.due LIMIT 1""",
            (self.executor.clock.now().t,),
        ).fetchone()
        if due:
            self.executor.delivery(due)
            return True
        return False

    def _lower_step(self) -> bool:
        db = self.store.db
        if self.executor.reconciler.cancel_step("QUEUED") or self._attempt_step(
            "FROZEN", self.executor.send
        ):
            return True
        if self._planner_completion():
            return True
        if self._attempt_step("REJECTED", self.executor.rejected) or self._attempt_step(
            "VERIFY", self.executor.verify
        ):
            return True
        if self.store.complete_ready_cancel():
            return True
        for row in db.execute(
            "SELECT id FROM tasks WHERE state IN ('PLANNING','ACTIVE') ORDER BY rowid"
        ):
            task = self.store.task(row[0])
            key = (task["id"], task["revision"])
            if task["state"] == "PLANNING":
                if key not in self.pending:
                    self.pending[key] = self.planner.request(task)
                    return True
                continue
            states = dict(
                db.execute("SELECT node,state FROM nodes WHERE task=? AND rev=?", key)
            )
            graph = PlanGraph.decode(task["graph"])
            for node in graph.nodes:
                if states[node.id] != "READY" or any(
                    states[p] != "DONE" for p in node.depends_on
                ):
                    continue
                if (
                    node.depends_on_one_of
                    and sum(states[p] == "DONE" for p in node.depends_on_one_of) != 1
                ):
                    continue
                if node.when:
                    group = next(
                        (
                            join.depends_on_one_of
                            for join in graph.nodes
                            if node.id in join.depends_on_one_of
                        ),
                        (node.id,),
                    )
                    candidates = [
                        n
                        for n in graph.nodes
                        if n.id in group and states[n.id] != "SKIPPED"
                    ]
                    grades = {
                        n.id: self.executor.branch_guard(task, n) for n in candidates
                    }
                    selected = [
                        identity for identity, val in grades.items() if val == "TRUE"
                    ]
                    if len(selected) != 1 or "UNKNOWN" in grades.values():
                        self.executor.block(
                            task,
                            {
                                "status": "NEED_EVIDENCE",
                                "reason": "exclusive branch ambiguous",
                                "conditions": grades,
                            },
                        )
                        return True
                    if any(states[i] == "READY" and i != selected[0] for i in group):
                        with self.store.transaction():
                            db.executemany(
                                "UPDATE nodes SET state='SKIPPED' WHERE task=? AND rev=? AND node=? AND state='READY'",
                                [(*key, i) for i in group if i != selected[0]],
                            )
                        return True
                if node.internal_reconcile:
                    cp = db.execute(
                        "SELECT evidence FROM resync_checkpoints WHERE task=? AND rev=? AND active=1",
                        (key[0], key[1] - 1),
                    ).fetchone()
                    if not cp:
                        self.executor.block(
                            task,
                            {
                                "status": "NEED_EVIDENCE",
                                "reason": "missing reconciliation checkpoint",
                            },
                        )
                        return True
                    with self.store.transaction():
                        db.execute(
                            "UPDATE nodes SET state='DONE' WHERE task=? AND rev=? AND node=?",
                            (*key, node.id),
                        )
                        self.store.event(
                            task["id"],
                            "internal_reconciled",
                            {"node": node.id, "evidence": json.loads(cp[0])},
                        )
                    return True
                try:
                    self.executor.prepare(task, node)
                except Blocked as exc:
                    body = self.executor.world.snapshot(task).body
                    self.executor.block(
                        task,
                        {
                            **asdict(exc.gap),
                            "capability_id": node.capability,
                            "node": node.id,
                            "body_ref": {
                                k: body[k] for k in ("body_id", "profile_revision")
                            },
                        },
                    )

                return True
            if "REOBSERVE" in states.values() and "ACTIVE" not in states.values():
                with self.store.transaction():
                    db.execute(
                        "UPDATE tasks SET state='REOBSERVE' WHERE id=? AND revision=? AND state='ACTIVE'",
                        key,
                    )
                return True
        return False

    def _reconcile_step(self, lane: ReadLane) -> bool:
        db = self.store.db
        now = self.executor.clock.now().t
        if self.executor.reconciler.cancel_step("READ", read_lane=lane):
            return True
        settling = db.execute(
            """SELECT a.* FROM attempts a LEFT JOIN read_schedule s ON s.inv=a.inv
            WHERE a.state IN ('CANCEL_SETTLING','CANCEL_FENCED') AND COALESCE(1+s.backoff,0)=? AND COALESCE(s.due,0)<=? ORDER BY a.rowid LIMIT 1""",
            (lane, now),
        ).fetchone()
        if settling:
            self.executor.finish_cancel(settling)
            return True
        unknown = db.execute(
            """SELECT a.* FROM attempts a LEFT JOIN read_schedule s ON s.inv=a.inv
              WHERE a.state IN ('UNKNOWN','PENDING','CREATE_POSSIBLY_SENT','RECOVER') AND COALESCE(1+s.backoff,0)=? AND COALESCE(s.due,0)<=?
              ORDER BY a.rowid LIMIT 1""",
            (lane, now),
        ).fetchone()
        if unknown:
            self.executor.reconciler.lookup(unknown)
            return True
        required = db.execute(
            """SELECT a.* FROM attempts a JOIN pending_execution_reads p ON p.inv=a.inv
             LEFT JOIN read_schedule s ON s.inv=a.inv WHERE a.state='ADMITTED' AND COALESCE(1+s.backoff,0)=? AND COALESCE(s.due,0)<=?
             ORDER BY a.rowid LIMIT 1""",
            (lane, now),
        ).fetchone()
        if required:
            self.executor.read(required)
            return True
        return self._attempt_step("ADMITTED", self.executor.read, read_lane=lane)

    def _deadline_step(self) -> bool:
        db = self.store.db
        for row in db.execute("""SELECT a.* FROM attempts a JOIN tasks t ON t.id=a.task
                 WHERE a.state='FROZEN' AND t.state='ACTIVE' AND t.revision=a.rev ORDER BY a.rowid"""):
            deadline = stamp(json.loads(row["invocation"])["start_deadline"])
            if definitely_before(
                self.executor.clock.now(), deadline, self.executor.clock
            ):
                continue
            with self.store.transaction():
                db.execute(
                    "UPDATE attempts SET state='WITHDRAWN' WHERE inv=?", (row["inv"],)
                )
                db.execute(
                    "UPDATE tasks SET state='BLOCKED',gap=? WHERE id=? AND state='ACTIVE'",
                    (
                        jcs_bytes(
                            {
                                "status": "BLOCKED",
                                "reason": "start deadline no longer open",
                            }
                        ),
                        row["task"],
                    ),
                )
                self.store.queue_control(row["inv"], "REVOKE")
                self.store.event(
                    row["task"],
                    "dispatch_denied",
                    {
                        "invocation_id": row["inv"],
                        "reason": "start deadline no longer open",
                    },
                )
            return True
        return False

    def _attempt_step(
        self,
        state: str,
        action: Callable[[sqlite3.Row], None],
        *,
        read_lane: ReadLane = ReadLane.INITIAL,
    ) -> bool:
        db = self.store.db
        row = db.execute(
            """SELECT a.* FROM attempts a JOIN tasks t ON t.id=a.task
             LEFT JOIN read_schedule s ON s.inv=a.inv
             WHERE a.state=? AND a.rev=t.revision AND (t.state='ACTIVE' OR
               (t.state='BLOCKED' AND a.state='ADMITTED' AND EXISTS(SELECT 1 FROM briefs b WHERE b.inv=a.inv AND b.closed=0)
               AND NOT EXISTS(SELECT 1 FROM brief_controls c WHERE c.inv=a.inv)))
             AND (a.state!='FROZEN' OR NOT EXISTS(SELECT 1 FROM inbox i WHERE i.task=a.task AND i.kind='event' AND i.processed=0))
                 AND (a.state!='FROZEN' OR NOT EXISTS(SELECT 1 FROM baseline_holds h WHERE
                  h.body=json_extract(CAST(a.invocation AS TEXT),'$.body_ref.body_id')))
             AND (a.state!='ADMITTED' OR (COALESCE(1+s.backoff,0)=? AND COALESCE(s.due,0)<=?)) ORDER BY a.rowid LIMIT 1""",
            (state, read_lane, self.executor.clock.now().t),
        ).fetchone()
        if row:
            try:
                action(row)
            except Blocked as exc:
                self.executor.block(self.store.task(row["task"]), asdict(exc.gap))
            return True
        return False

    def _planner_completion(self) -> bool:
        db = self.store.db
        for key, ticket in self.pending.items():
            task = self.store.task(key[0])
            if task["revision"] != key[1] or task["state"] != "PLANNING":
                self.pending.pop(key)
                ticket.cancel()
                with self.store.transaction():
                    self.store.event(
                        key[0],
                        "stale_plan_discarded",
                        {
                            "revision": key[1],
                            "current_revision": task["revision"],
                            "state": task["state"],
                        },
                    )
                return True
            if ticket.done():
                graph = self.pending.pop(key).result()
                with self.store.transaction():
                    if db.execute(
                        "UPDATE tasks SET state='ACTIVE',graph=? WHERE id=? AND revision=? AND state='PLANNING'",
                        (jcs_bytes(graph.encode()), *key),
                    ).rowcount:
                        db.execute(
                            "INSERT INTO graphs VALUES(?,?,?)",
                            (*key, jcs_bytes(graph.encode())),
                        )
                        db.executemany(
                            "INSERT INTO nodes VALUES(?,?,?,'READY')",
                            [(*key, n.id) for n in graph.nodes],
                        )
                return True
        return False

    def reobserve(self, task_id: str) -> None:
        task = self.store.task(task_id)
        if task["state"] == "UNKNOWN":
            with self.store.transaction():
                self.store.db.execute(
                    "UPDATE tasks SET state='ACTIVE' WHERE id=? AND revision=? AND state='UNKNOWN'",
                    (task_id, task["revision"]),
                )
            return
        if task["state"] not in ("ACTIVE", "REOBSERVE") or task["graph"] is None:
            return
        graph = PlanGraph.decode(task["graph"])
        nodes = {n.id: n for n in graph.nodes}
        rows = self.store.db.execute(
            """SELECT a.node,a.inv,(SELECT r.payload FROM admission_reads r
            WHERE r.inv=a.inv AND r.operation='lookupInvocation' ORDER BY seq DESC LIMIT 1) AS proof
            FROM nodes n JOIN attempts a ON a.task=n.task AND a.rev=n.rev AND a.node=n.node
            WHERE a.task=? AND a.rev=? AND n.state='REOBSERVE' AND a.state='ABSENCE_PROVEN'
            AND NOT EXISTS (SELECT 1 FROM attempts newer WHERE newer.task=a.task AND newer.rev=a.rev
                           AND newer.node=a.node AND newer.number>a.number)
            ORDER BY a.node=?,a.rowid""",
            (task_id, task["revision"], graph.terminal),
        ).fetchall()
        for row in rows:
            self._reobserve_node(task, graph, nodes[row["node"]], row)

    def _reobserve_node(
        self, task: Wire, graph: PlanGraph, node: PlanNode, row: sqlite3.Row
    ) -> None:
        clock = self.executor.clock
        checked = stamp(json.loads(row["proof"])["checked_at"])
        terminal = node.id == graph.terminal
        report = {}
        observations = {}
        for predicate in dict.fromkeys(
            [node.predicate] + ([graph.goal_predicate] if terminal else [])
        ):
            obs = self.executor.world.observe(task, predicate)
            truth = self.executor.verifier.effect_holds(task, predicate, obs)
            if obs is None or truth == "UNKNOWN":
                return
            seen, read = (
                clock.bounds(t, checked.clock_domain) for t in (obs.captured, checked)
            )
            if seen is None or read is None or seen.lower < read.upper:
                return
            report[predicate] = {"value": truth, "ref": obs.ref}
            observations[predicate] = obs
        db = self.store.db
        key = (task["id"], task["revision"])
        done = report[node.predicate]["value"] == "TRUE"
        with self.store.transaction():
            current = self.store.task(task["id"])
            if current["revision"] != task["revision"] or current["state"] not in (
                "ACTIVE",
                "REOBSERVE",
            ):
                return
            if not db.execute(
                "UPDATE nodes SET state=? WHERE task=? AND rev=? AND node=? AND state='REOBSERVE'",
                ("DONE" if done else "READY", *key, node.id),
            ).rowcount:
                return
            self.store.event(
                task["id"],
                "absence_reobserved",
                {"invocation_id": row["inv"], "node": node.id, "evidence": report},
            )
            if terminal and done:
                # This subject is the accepted task revision. No provider execution
                # or execution acceptance can be inferred from a proven absence.
                accepted = db.execute(
                    "SELECT 1 FROM goal_revisions WHERE task=? AND rev=?", key
                ).fetchone()
                unfinished = db.execute(
                    "SELECT 1 FROM nodes WHERE task=? AND rev=? AND state NOT IN ('DONE','SKIPPED')",
                    key,
                ).fetchone()
                if unfinished:
                    db.execute(
                        "UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=?",
                        (*key, node.id),
                    )
                else:
                    doc = self.executor.verifier.build_verification(
                        task,
                        graph.goal_predicate,
                        observations[graph.goal_predicate],
                        {"kind": "TASK_REVISION", "id": task["id"]},
                        self.store.new("verify"),
                        accepted="TRUE" if accepted else "UNKNOWN",
                        terminated="TRUE",
                    )
                    self.executor.record_verification(doc)
                    db.execute(
                        "UPDATE tasks SET state=? WHERE id=?",
                        (
                            "SUCCESS"
                            if doc["verdict"] == "SUCCESS"
                            else "REPLAN_REQUIRED",
                            task["id"],
                        ),
                    )
                    return
            db.execute(
                "UPDATE tasks SET state='ACTIVE' WHERE id=? AND revision=? AND state='REOBSERVE'",
                key,
            )

    def run_until_idle(self, max_steps: int = 1000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return
        raise TimeoutError("driver step budget exhausted")
