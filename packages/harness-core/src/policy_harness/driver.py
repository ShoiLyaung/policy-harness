import json
from concurrent.futures import Future
from dataclasses import asdict

from .canonical import jcs_bytes
from .executor import Executor
from .model import Blocked, stamp
from .plan import PlanGraph, Planner


class Driver:
    """Single-owner cooperative driver. Ports return bounded snapshots or pending tickets."""

    def __init__(self, executor: Executor, planner: Planner) -> None:
        self.executor = executor
        self.store = executor.store
        self.planner = planner
        with self.store.transaction():
            self.store.db.execute("""UPDATE attempts SET state='RECOVER' WHERE state='ADMITTED' AND EXISTS
                (SELECT 1 FROM tasks t WHERE t.id=attempts.task AND t.state='ACTIVE' AND t.revision=attempts.rev)""")
            self.store.db.execute("""INSERT OR IGNORE INTO brief_controls SELECT a.inv,'END' FROM attempts a
                 JOIN briefs b ON b.inv=a.inv WHERE b.closed=0 AND a.state IN ('VERIFY','CLOSED')""")
        self.pending: dict[tuple[str, int], Future[PlanGraph]] = {}

    def step(self) -> bool:
        db = self.store.db
        pending = db.execute(
            "SELECT message_id,payload FROM control_outbox WHERE delivered=0 ORDER BY rowid LIMIT 1"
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
        if self.executor.reconciler.cancel_step():
            return True
        settling = db.execute(
            """SELECT a.* FROM attempts a LEFT JOIN read_schedule s ON s.inv=a.inv
            WHERE a.state IN ('CANCEL_SETTLING','CANCEL_FENCED') AND COALESCE(s.due,0)<=? ORDER BY a.rowid LIMIT 1""",
            (self.executor.clock.now().t,),
        ).fetchone()
        if settling:
            self.executor.finish_cancel(settling)
            return True
        unknown = db.execute(
            """SELECT a.* FROM attempts a LEFT JOIN read_schedule s ON s.inv=a.inv
              WHERE a.state IN ('UNKNOWN','PENDING','CREATE_POSSIBLY_SENT','RECOVER') AND COALESCE(s.due,0)<=?
              ORDER BY a.rowid LIMIT 1""",
            (self.executor.clock.now().t,),
        ).fetchone()
        if unknown:
            self.executor.reconciler.lookup(unknown)
            return True
        required = db.execute(
            """SELECT a.* FROM attempts a JOIN pending_execution_reads p ON p.inv=a.inv
             LEFT JOIN read_schedule s ON s.inv=a.inv WHERE a.state='ADMITTED' AND COALESCE(s.due,0)<=?
             ORDER BY a.rowid LIMIT 1""",
            (self.executor.clock.now().t,),
        ).fetchone()
        if required:
            self.executor.read(required)
            return True
        due = db.execute(
            """SELECT a.* FROM attempts a JOIN briefs b ON b.inv=a.inv JOIN tasks t ON t.id=a.task
              WHERE b.closed=0 AND NOT EXISTS(SELECT 1 FROM pending_execution_reads p WHERE p.inv=a.inv) AND b.due<=? AND a.state='ADMITTED' AND t.revision=a.rev AND t.state='ACTIVE'
              ORDER BY b.due LIMIT 1""",
            (self.executor.clock.now().t,),
        ).fetchone()
        if due:
            self.executor.delivery(due)
            return True
        for state, action in (
            ("REJECTED", self.executor.rejected),
            ("ADMITTED", self.executor.read),
            ("VERIFY", self.executor.verify),
            ("FROZEN", self.executor.send),
        ):
            row = db.execute(
                """SELECT a.* FROM attempts a JOIN tasks t ON t.id=a.task
                 WHERE a.state=? AND a.rev=t.revision AND t.state='ACTIVE'
                 AND (a.state!='FROZEN' OR NOT EXISTS(SELECT 1 FROM baseline_holds h WHERE
                      h.body=json_extract(CAST(a.invocation AS TEXT),'$.body_ref.body_id')))
                 AND (a.state!='ADMITTED' OR COALESCE((SELECT due FROM read_schedule WHERE inv=a.inv),0)<=?) ORDER BY a.rowid LIMIT 1""",
                (state, self.executor.clock.now().t),
            ).fetchone()
            if row:
                try:
                    action(row)
                except Blocked as exc:
                    self.executor.block(self.store.task(row["task"]), asdict(exc.gap))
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
                if not self.pending[key].done():
                    continue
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
        return False

    def reobserve(self, task_id: str) -> None:
        task = self.store.task(task_id)
        if task["state"] == "REOBSERVE":
            row = self.store.db.execute(
                """SELECT a.node,a.inv,r.payload FROM attempts a JOIN admission_reads r ON r.inv=a.inv
                       WHERE a.task=? AND a.rev=? AND a.state='ABSENCE_PROVEN' AND r.operation='lookupInvocation'
                       ORDER BY r.seq DESC LIMIT 1""",
                (task_id, task["revision"]),
            ).fetchone()
            if row is None:
                return
            graph = PlanGraph.decode(task["graph"])
            node = next(n for n in graph.nodes if n.id == row["node"])
            checked = stamp(json.loads(row["payload"])["checked_at"])
            report = {}
            for predicate in dict.fromkeys(
                [node.predicate]
                + ([graph.goal_predicate] if node.id == graph.terminal else [])
            ):
                obs = self.executor.world.observe(task, predicate)
                truth = self.executor.verifier.effect_holds(task, predicate, obs)
                if obs is None or truth == "UNKNOWN":
                    return
                a, b = (
                    self.executor.clock.bounds(t, checked.clock_domain)
                    for t in (obs.captured, checked)
                )
                if a is None or b is None or a.lower < b.upper:
                    return
                report[predicate] = {"value": truth, "ref": obs.ref}
            done = all(f["value"] == "TRUE" for f in report.values())
            with self.store.transaction():
                if self.store.db.execute(
                    "UPDATE tasks SET state=? WHERE id=? AND revision=? AND state='REOBSERVE'",
                    (
                        "SUCCESS" if done and node.id == graph.terminal else "ACTIVE",
                        task_id,
                        task["revision"],
                    ),
                ).rowcount:
                    self.store.db.execute(
                        "UPDATE nodes SET state=? WHERE task=? AND rev=? AND node=?",
                        (
                            "DONE" if done else "READY",
                            task_id,
                            task["revision"],
                            node.id,
                        ),
                    )
                    self.store.event(
                        task_id,
                        "absence_reobserved",
                        {"invocation_id": row["inv"], "evidence": report},
                    )
            return
        with self.store.transaction():
            self.store.db.execute(
                "UPDATE tasks SET state='ACTIVE' WHERE id=? AND state='UNKNOWN'",
                (task_id,),
            )

    def run_until_idle(self, max_steps: int = 1000) -> None:
        for _ in range(max_steps):
            if not self.step():
                return
        raise TimeoutError("driver step budget exhausted")
