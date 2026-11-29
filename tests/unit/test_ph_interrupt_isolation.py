from policy_harness.plan import ThreadPlanner

from .fakes.planner import StalledPlanner
from .scenario.correction import correction, start_red


def test_interrupt_isolation_stalled_planner(rig, scenarios_dir, example):
    start_red(rig, scenarios_dir)
    active = rig.task
    stalled = StalledPlanner(rig.planner.graphs[1])
    threaded = ThreadPlanner(stalled)
    rig.driver.planner = threaded
    other = rig.api.submit_task(
        "operator", "concurrent", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.until(stalled.entered.is_set)
    assert stalled.entered.wait(1)
    try:
        correction(rig, example)
        rig.until(lambda: bool(rig.s1.cancel_keys))
        assert rig.api.query_task("operator", active)["goal_revision"] == 2
        assert rig.store.one("SELECT frozen FROM outbox")[0] == 1
        rig.api.cancel_task("operator", other, "withdraw")
    finally:
        stalled.release.set()
        threaded.close()
    rig.driver.plan()
    assert rig.store.one(
        "SELECT 1 FROM trace WHERE task=? AND kind='stale_plan'", (other,)
    )
