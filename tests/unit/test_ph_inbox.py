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


@pytest.mark.parametrize("reverse", [False, True], ids=["in-order", "reordered"])
def test_contiguous_fence_then_reevaluate_still_resyncs(rig, example, reverse):
    from .test_ph_stream_interleavings import review_event

    rig.start_frozen()
    rig.executor.send()
    obs, cancel = correction(rig, example, deliver=False)
    review = review_event(rig, example)
    review["event_id"] = "review"
    review = rig.monitor.publish(rig.task, review, deliver=False)
    packets = [review, cancel, obs] if reverse else [obs, cancel, review]
    for index, packet in enumerate(packets):
        rig.inbox.ingest("monitor.local", rig.task, packet)
        if reverse and index < 2:
            assert rig.api.query_task("operator", rig.task)["goal_revision"] == 1
    while rig.inbox.drain():
        pass
    assert rig.store.one("SELECT frozen FROM outbox")[0] == 1
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 2
    assert rig.store.one("SELECT count(*) FROM inbox WHERE processed=1")[0] == 3


@pytest.mark.parametrize("state", ["SUCCESS", "FAILED", "CANCEL_REQUESTED"])
@pytest.mark.parametrize("disposition", ["REEVALUATE", "CANCEL_AFFECTED"])
def test_inbox_preserves_protected_task_states(rig, example, state, disposition):
    from .test_ph_stream_interleavings import review_event

    rig.start_frozen()
    rig.executor.send()
    obs, cancel = correction(rig, example, deliver=False)
    event = (
        cancel
        if disposition == "CANCEL_AFFECTED"
        else {**review_event(rig, example), "producer": cancel["producer"]}
    )
    with rig.store.transaction() as tx:
        tx.db.execute("UPDATE tasks SET state=? WHERE task=?", (state, rig.task))
    for packet in (obs, event):
        rig.inbox.ingest("monitor.local", rig.task, packet)
    assert tuple(rig.store.one("SELECT state,rev FROM tasks")) == (state, 1)
    assert rig.store.one("SELECT count(*) FROM inbox WHERE processed=1")[0] == 2


def test_presend_correction_holds_retry_until_contiguous(rig, example):
    from dataclasses import replace

    from policy_harness.plan import PlanGraph

    pick = rig.planner.graphs[1].nodes[0]
    rig.planner.graphs[2] = PlanGraph(
        (replace(pick, params={"target_id": "cup.blue"}),), pick.id
    )
    rig.start_frozen()
    obs, event = correction(rig, example, deliver=False)

    def interrupt():
        rig.monitor.on_push = None
        rig.inbox.ingest("monitor.local", rig.task, event)

    rig.monitor.on_push = interrupt
    rig.world.retry_allowed = True
    assert rig.executor.send()
    rig.restart()
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    assert rig.store.one("SELECT count(*) FROM attempts")[0] == 1
    rig.inbox.ingest("monitor.local", rig.task, obs)
    assert rig.inbox.drain()
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 2
    rig.until(lambda: rig.s0.activations)
    dispatched = rig.s1.inputs[rig.s0.activations[0]]
    assert (dispatched["goal_revision"], dispatched["params"]["target_id"]) == (
        2,
        "cup.blue",
    )


def test_completed_gap_stops_replay_crash_hook(rig, example):
    from .test_ph_stream_interleavings import confirm, segment

    task = rig.start()
    cp = rig.inbox.open_gap(task, "monitor.local", rig.monitor.boot, 3, 3)
    segment(rig, task, example)
    confirm(rig, task)
    assert rig.inbox.complete_gap(rig.driver.recovery)
    calls = []
    rig.executor.cut = calls.append
    rig.monitor.publish(
        task,
        {**example("observation.utterance-new-request"), "observation_id": "later"},
    )
    assert rig.inbox.step() and not rig.inbox.complete_gap(rig.driver.recovery)
    assert tuple(
        rig.store.one(
            "SELECT state,processed FROM resync_checkpoints WHERE id=?", (cp,)
        )
    ) == ("ACTIVE", 4)
    assert not calls


def test_runtime_writes_use_immediate_transactions(rig):
    statements = []
    rig.store.db.set_trace_callback(statements.append)
    rig.inbox.register_stream("monitor.local", "another.boot", 0)
    rig.start()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    with rig.store.transaction() as tx:
        tx.event(rig.task, "probe", {})
    active = False
    for sql in statements:
        command = sql.strip().split()[0].upper()
        if command == "BEGIN":
            assert sql == "BEGIN IMMEDIATE"
            active = True
        elif command in ("COMMIT", "ROLLBACK"):
            active = False
        elif command in ("INSERT", "UPDATE", "DELETE", "REPLACE"):
            assert active, sql
    assert not active


@pytest.mark.parametrize("reopen", [False, True], ids=["live", "restart"])
def test_protection_before_first_brief_reobserves(rig, example, reopen):
    rig.start_frozen()
    event = example("event.baseline-fall-idle")
    event["scope"].update(task_id=rig.task, resource_ids=["RH"])
    receipt = rig.s0.protect(event)
    rig.inbox.ingest("s0.local", rig.task, receipt)
    if reopen:
        # Reproduce the earlier store after receipt commit and before any phase delivery.
        with rig.store.transaction() as tx:
            tx.db.execute("UPDATE attempts SET state='FROZEN'")
            tx.db.execute("UPDATE nodes SET state='WAIT'")
        rig.restart()
    rig.driver.run_until_idle()
    assert tuple(
        rig.store.one(
            "SELECT a.state,n.state FROM attempts a JOIN nodes n USING(task,rev,node)"
        )
    ) == ("BLOCKED", "REOBSERVE")
    assert not rig.s0.activations and not rig.store.one("SELECT 1 FROM cancel_intents")
    assert [m.get("operation") for m in rig.monitor.messages] == ["REVOKE"]
    rig.s0.protection_epoch += 1
    rig.s0.protected.clear()
    rig.world.retry_allowed = True
    rig.until(lambda: len(rig.s0.activations) == 1)
    assert len(rig.store.rows("SELECT inv FROM attempts")) == 2
