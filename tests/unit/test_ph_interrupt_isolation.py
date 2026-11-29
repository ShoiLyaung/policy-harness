import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from policy_harness.plan import ThreadPlanner

from .test_ph_reconcile import frozen


def test_interrupt_isolation_stalled_planner(rig, attach_inbox, example):
    r = rig
    row = frozen(r)
    r.provider.auto_finish = False
    r.driver.step()
    r.driver.step()
    entered, release = Event(), Event()
    graph = r.planner.plans["primary"]

    def stalled(snapshot):
        entered.set()
        if not release.wait(10):
            raise TimeoutError
        return graph

    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            r.driver.planner = ThreadPlanner(pool, stalled)
            second = r.api.submit_task("user", "second", r.intent).task_id
            assert r.driver.step() and entered.wait(2)
            inbox = attach_inbox(r)
            inbox.subscribe("monitor.local", "monitor.01", 16)
            msg = example("event.user-correction-interrupt")
            msg["scope"]["task_id"] = r.task
            msg["detection"]["phase_contexts"][0].update(
                task_id=r.task,
                brief_id=json.loads(row["brief"])["brief_id"],
                plan_node_id="find",
                invocation_id=row["inv"],
                execution_id="exec." + row["inv"],
            )
            inbox.ingest(r.task, "monitor.local", msg)
            assert r.store.task(r.task)["state"] == "FENCED"
            assert (
                r.store.db.execute("SELECT inv FROM cancel_intents").fetchone()[0]
                == row["inv"]
            )
            r.api.cancel_task("user", second, "stop-planning")
            assert r.driver.step() and r.driver.step()
            assert (
                r.provider.executions["exec." + row["inv"]]["cancel"]["state"]
                == "ACCEPTED"
            )
            assert not release.is_set()
        finally:
            release.set()
    r.driver.run_until_idle()
    assert r.store.task(second)["graph"] is None
