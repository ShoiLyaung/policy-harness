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


def test_inbox_baseline_scope(rig, example):
    task = rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts"))
    event = example("event.baseline-fall-idle")
    event["scope"]["task_id"] = task
    event["scope"]["resource_ids"] = ["L"]
    receipt = rig.s0.protect(event)
    message = rig.monitor.publish(task, event, deliver=False)
    rig.inbox.ingest("monitor.local", task, message)
    rig.driver.run_until_idle()
    assert not rig.s0.activations and not rig.monitor.messages
    assert rig.store.one("SELECT rid FROM resource_fences")[0] == "*"
    rig.inbox.ingest("s0.local", task, receipt)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "BLOCKED"
    assert not rig.s0.activations
    rig.world.retry_allowed = True
    rig.until(lambda: rig.s0.activations)
    assert not rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")
    assert not rig.s1.cancel_keys


def test_inbox_restart_inside_retained_segment(rig, scenarios_dir, example):
    from .scenario.correction import confirmation

    start_red(rig, scenarios_dir, frozen=True)
    cp = rig.inbox.open_gap(rig.task, "monitor.local", rig.monitor.boot, 3, 4)
    rig.monitor.sequence = 2
    rig.inputs.records[(rig.task, "operator", 1)] = confirmation(rig)
    first = rig.monitor.publish(
        rig.task, example("observation.utterance-new-request"), deliver=False
    )
    rig.inbox.ingest("monitor.local", rig.task, first)
    rig.restart()
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT processed FROM resync_checkpoints")[0] == 3
    assert rig.api.query_task("operator", rig.task)["state"] == "RESYNC"
    rig.monitor.publish(
        rig.task,
        {**example("observation.utterance-new-request"), "observation_id": "obs.next"},
    )
    rig.until(
        lambda: (
            rig.store.one("SELECT state FROM resync_checkpoints WHERE id=?", (cp,))[0]
            == "ACTIVE"
        )
    )
    assert not rig.s0.activations


def test_inbox_baseline_needs_correlated_receipt(rig, example):
    rig.start()
    event = example("event.baseline-fall-idle")
    event["scope"]["task_id"] = rig.task
    receipt = rig.s0.protect(event)
    rig.inbox.ingest(
        "monitor.local", rig.task, rig.monitor.publish(rig.task, event, deliver=False)
    )
    rig.inbox.ingest("s0.local", rig.task, {**receipt, "event_ref": "another.event"})
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")
