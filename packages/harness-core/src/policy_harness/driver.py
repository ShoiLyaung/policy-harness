from concurrent.futures import Future
from dataclasses import asdict

from .canonical import jcs_bytes
from .executor import Executor
from .model import Blocked
from .plan import PlanGraph, Planner


class Driver:
    """Single-owner cooperative driver. Ports return bounded snapshots or pending tickets."""

    def __init__(self, executor: Executor, planner: Planner) -> None:
        self.executor = executor
        self.store = executor.store
        self.planner = planner
        self.pending: dict[tuple[str, int], Future[PlanGraph]] = {}

    def step(self) -> bool:
        db = self.store.db
        if self.executor.reconciler.cancel_step():
            return True
        unknown = db.execute(
            """SELECT a.* FROM attempts a LEFT JOIN read_schedule s ON s.inv=a.inv
              WHERE a.state IN ('UNKNOWN','PENDING','CREATE_POSSIBLY_SENT') AND COALESCE(s.due,0)<=?
              ORDER BY a.rowid LIMIT 1""",
            (self.executor.clock.now().t,),
        ).fetchone()
        if unknown:
            self.executor.reconciler.lookup(unknown)
            return True
        due = db.execute(
            """SELECT a.* FROM attempts a JOIN briefs b ON b.inv=a.inv JOIN tasks t ON t.id=a.task
              WHERE b.closed=0 AND b.due<=? AND a.state='ADMITTED' AND t.revision=a.rev AND t.state='ACTIVE'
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
                 WHERE a.state=? AND a.rev=t.revision AND t.state='ACTIVE' AND (a.state!='ADMITTED' OR COALESCE((SELECT due FROM read_schedule WHERE inv=a.inv),0)<=?) ORDER BY a.rowid LIMIT 1""",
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
                        db.executemany(
                            "INSERT INTO nodes VALUES(?,?,?,'READY')",
                            [(*key, n.id) for n in graph.nodes],
                        )
                return True
            states = dict(
                db.execute("SELECT node,state FROM nodes WHERE task=? AND rev=?", key)
            )
            for node in PlanGraph.decode(task["graph"]).nodes:
                if states[node.id] != "READY" or any(
                    states[p] != "DONE" for p in node.depends_on
                ):
                    continue
                if (
                    node.depends_on_one_of
                    and sum(states[p] == "DONE" for p in node.depends_on_one_of) != 1
                ):
                    continue
                try:
                    self.executor.prepare(task, node)
                except Blocked as exc:
                    self.executor.block(task, asdict(exc.gap))
                return True
        return False

    def reobserve(self, task_id: str) -> None:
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
