import pytest


@pytest.mark.parametrize("change", ["fence", "revision"])
def test_driver_discards_stale_ticket(rig, change):
    rig.start()
    assert rig.lanes.run("core.plan")
    key = (rig.task, 1)
    assert key in rig.planning.pending
    with rig.store.transaction() as tx:
        if change == "revision":
            tx.db.execute("UPDATE tasks SET rev=2 WHERE task=?", (rig.task,))
        else:
            tx.db.execute("UPDATE tasks SET state='RESYNC' WHERE task=?", (rig.task,))
    assert rig.driver.step()
    assert key not in rig.planning.pending and not rig.store.one("SELECT 1 FROM graphs")
    assert (
        rig.store.one("SELECT kind FROM task_events ORDER BY seq DESC")[0]
        == "stale_plan"
    )
