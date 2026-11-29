import pytest

from .scenario.correction import correction, start_red


def test_inbox_order_and_authentication(rig, scenarios_dir, example):
    start_red(rig, scenarios_dir)
    obs, event = correction(rig, example, deliver=False)
    with pytest.raises(PermissionError):
        rig.inbox.ingest("untrusted", rig.task, event)
    rig.inbox.ingest("monitor.local", rig.task, event)
    assert rig.store.one("SELECT frozen FROM outbox")[0] == 1
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 1
    rig.inbox.ingest("monitor.local", rig.task, obs)
    rig.inbox.drain()
    rig.inbox.ingest("monitor.local", rig.task, event)
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 2
    assert rig.store.one("SELECT seq FROM producer_cursors")[0] == 2


@pytest.mark.parametrize("cut", ["before_checkpoint_commit", "after_checkpoint_commit"])
def test_inbox_checkpoint_crash(rig, scenarios_dir, example, cut):
    from .scenario.correction import confirmation
    from .test_ph_crash_matrix import SimulatedCrash

    start_red(rig, scenarios_dir, frozen=True)
    stream = rig.monitor
    rig.inputs.records[(rig.task, "operator", 1)] = confirmation(rig)
    cp = rig.inbox.open_gap(rig.task, "monitor.local", stream.boot, 3, 3)
    stream.sequence = 2
    stream.publish(rig.task, example("observation.utterance-new-request"))

    def crash(point):
        if point == cut:
            raise SimulatedCrash

    rig.executor.cut = crash
    with pytest.raises(SimulatedCrash):
        rig.driver.run_until_idle()
    rig.restart()
    rig.until(
        lambda: (
            rig.store.one("SELECT state FROM resync_checkpoints WHERE id=?", (cp,))[0]
            == "ACTIVE"
        )
    )
    assert rig.store.one("SELECT count(*) FROM goal_revisions")[0] == 2
    assert not rig.s0.activations
    rig.monitor.publish(rig.task, example("observation.utterance-new-request"))
    rig.driver.step()
    assert rig.store.one("SELECT processed FROM resync_checkpoints")[0] == 4
