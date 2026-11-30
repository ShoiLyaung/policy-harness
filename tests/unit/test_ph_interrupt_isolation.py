import pytest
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


def test_driver_lane_order(rig, example, monkeypatch):
    rig.s1.auto_finish = False
    first = rig.start_frozen()

    # Freeze a competing send while both attempts have no physical claims.
    def submit(key):
        return rig.api.submit_task(
            "operator", key, rig.intent, body=rig.s0.body_ref["body_id"]
        ).task_id

    older = submit("older")
    assert rig.driver.plan() and rig.driver.plan()
    sender = submit("sender")
    assert rig.driver.plan() and rig.driver.plan()
    assert rig.executor.prepare(
        rig.store.one("SELECT * FROM tasks WHERE task=?", (sender,)),
        rig.planner.graphs[1].nodes[0],
    )
    assert rig.executor.send()
    planner = submit("planner")
    assert rig.driver.plan()
    rig.monitor.publish(first["task"], example("observation.utterance-new-request"))
    rig.clock.advance(rig.briefs.period)
    count = len(rig.s1.calls)
    assert rig.driver.step() and rig.store.one("SELECT processed FROM inbox")[0] == 1
    assert len(rig.s1.calls) == count
    assert rig.driver.step() and [r.op for r in rig.s1.calls[count:]] == [
        "getExecution"
    ]
    before = len(rig.monitor.messages)
    assert rig.driver.step() and len(rig.monitor.messages) == before + 1
    assert rig.monitor.messages[-1]["phase"]["execution_id"]

    performed = []

    def verify():
        performed.append("verify")
        return True

    monkeypatch.setattr(rig.driver, "verify", verify)
    assert (
        rig.driver.step()
        and rig.store.one("SELECT state FROM attempts WHERE task=?", (sender,))[0]
        != "FROZEN"
    )
    assert (
        not rig.store.one("SELECT 1 FROM graphs WHERE task=?", (planner,))
        and not performed
    )
    # Close the denied send's phase before competing planner and graph lanes.
    rig.briefs.revoke_frozen()
    assert rig.driver.step() and rig.store.one(
        "SELECT 1 FROM graphs WHERE task=?", (planner,)
    )
    assert rig.driver.step() and performed == ["verify"]
    assert not rig.store.one("SELECT 1 FROM attempts WHERE task=?", (older,))


@pytest.mark.parametrize("change", ["fence", "revision"])
def test_driver_discards_stale_ticket(rig, change):
    rig.start()
    assert rig.driver.plan()
    key = (rig.task, 1)
    assert key in rig.driver.tickets
    with rig.store.transaction() as tx:
        if change == "revision":
            tx.db.execute("UPDATE tasks SET rev=2 WHERE task=?", (rig.task,))
        else:
            tx.db.execute("UPDATE tasks SET state='RESYNC' WHERE task=?", (rig.task,))
    assert rig.driver.step()
    assert key not in rig.driver.tickets and not rig.store.one("SELECT 1 FROM graphs")
    assert (
        rig.store.one("SELECT kind FROM task_events ORDER BY seq DESC")[0]
        == "stale_plan"
    )


def test_controls_and_cancel_progress_during_slow_lookup_retries(rig, monkeypatch):
    from policy_harness.s1.port import TransportIOError

    pick = rig.planner.graphs[1].nodes[0]
    rig.s1.auto_finish = False
    rig.start_frozen()
    # Two independently frozen attempts stand for requests already in flight at restart.
    for request in ("unknown-one", "unknown-two"):
        other = rig.api.submit_task(
            "operator", request, rig.intent, body=rig.s0.body_ref["body_id"]
        ).task_id
        assert rig.driver.plan() and rig.driver.plan()
        assert rig.executor.prepare(
            rig.store.one("SELECT * FROM tasks WHERE task=?", (other,)), pick
        )
    assert rig.executor.send()
    with rig.store.transaction() as tx:
        tx.db.execute(
            "UPDATE attempts SET state='RECONCILING',view='UNKNOWN' WHERE task!=?",
            (rig.task,),
        )
    exchange = rig.s1.exchange
    lookups = []

    def slow(req):
        if req.op == "lookupInvocation":
            lookups.append(req)
            rig.clock.advance(rig.driver.poll_ns + 1)
            raise TransportIOError("unavailable")
        return exchange(req)

    monkeypatch.setattr(rig.s1, "exchange", slow)
    assert rig.driver.step() and lookups
    rig.api.cancel_task("operator", rig.task, "stop")
    assert rig.driver.step() and rig.monitor.messages[-1]["operation"] == "REVOKE"
    for _ in range(3):
        if rig.s1.cancel_keys:
            break
        assert rig.driver.step()
    assert next(iter(rig.s1.executions.values()))["cancel"]["state"] == "ACCEPTED"


@pytest.mark.parametrize("previous", ["refresh", "ordinary_poll", "failed_retry"])
def test_fresh_refresh_precedes_ready_planner(rig, previous):
    from .test_ph_reconcile import lost

    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    assert rig.driver.poll()
    if previous == "refresh":
        rig.clock.advance(rig.briefs.period)
        assert rig.driver.step()
    else:
        rig.clock.advance(rig.driver.poll_ns)
        if previous == "failed_retry":
            rig.s1.faults["getExecution"].append(("before", lost()))
        assert rig.driver.poll()
        if previous == "failed_retry":
            # Main resumes refresh only after a qualified live GET.
            rig.clock.advance(rig.driver.poll_ns)
            assert rig.driver.poll()
    task = rig.api.submit_task(
        "operator", "other", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    assert rig.driver.plan()
    rig.clock.advance(rig.briefs.period)
    before = len(rig.monitor.messages)
    assert rig.driver.step()
    assert (
        len(rig.monitor.messages) == before + 1
        and rig.monitor.messages[-1]["sent_at"]["t"] == rig.clock.now().t
    )
    assert not rig.store.one("SELECT 1 FROM graphs WHERE task=?", (task,))


@pytest.mark.parametrize("persisted", [False, True], ids=["queued", "outbox"])
def test_contiguous_interrupt_supersedes_undelivered_end(rig, example, persisted):
    import json

    from policy_harness.audit import trace

    from .test_ph_crash_matrix import SimulatedCrash

    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE state='VERIFY'"))

    # Delay an eligible END either side of its durable write, before Monitor receives it.
    def cut(point):
        if point == "before_phase_end":
            raise SimulatedCrash

    push = rig.monitor.push

    def stop_end(raw):
        if json.loads(raw).get("operation") == "END":
            raise SimulatedCrash
        push(raw)

    if persisted:
        rig.monitor.push = stop_end
    else:
        rig.executor.cut = cut
    with pytest.raises(SimulatedCrash):
        rig.driver.verify()
    old = json.loads(
        rig.store.one("SELECT message FROM brief_deliveries ORDER BY seq DESC")[0]
    )
    rig.monitor.push = push
    rig.executor.cut = lambda _: None
    obs, event = correction(rig, example, deliver=False)
    rig.inbox.ingest("monitor.local", rig.task, obs)
    rig.monitor.pending.append(("monitor.local", rig.task, event))
    assert rig.driver.step()
    rig.driver.run_until_idle()
    controls = [m for m in rig.monitor.messages if "operation" in m]
    assert [m["operation"] for m in controls] == ["REVOKE"]
    assert any(
        e["kind"] == "control_superseded" and e["data"].get("replacement") == "REVOKE"
        for e in trace(rig.store, rig.task)
    )
    if persisted:
        assert controls[0]["message_id"] != old["message_id"]
        assert controls[0]["command_seq"] > old["command_seq"]


@pytest.mark.parametrize(
    "outage", [False, True], ids=["control-backlog", "monitor-offline"]
)
def test_ready_stop_gets_turn_between_controls(rig, monkeypatch, outage):
    import json

    rig.s1.auto_finish = rig.s1.cancel_finish = False
    first = rig.start_frozen()
    other = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    assert rig.driver.plan() and rig.driver.plan()
    assert rig.executor.prepare(
        rig.store.one("SELECT * FROM tasks WHERE task=?", (other,)),
        rig.planner.graphs[1].nodes[0],
    )
    other_attempt = rig.store.one("SELECT * FROM attempts WHERE task=?", (other,))
    rig.briefs.deliver(other_attempt)
    assert rig.executor.send()
    rig.api.cancel_task("operator", first["task"], "stop-first")
    rig.api.cancel_task("operator", other, "stop-second")
    attempts = []
    push = rig.monitor.push

    def sink(raw):
        attempts.append(raw)
        if outage:
            raise OSError("monitor offline")
        push(raw)

    monkeypatch.setattr(rig.monitor, "push", sink)
    for _ in range(2):
        # A caller that continues stepping after a local I/O error still needs S1 progress.
        try:
            rig.driver.step()
        except OSError:
            pass
    assert len(rig.s1.cancel_keys) == 1 and len(attempts) == 1
    first_raw = attempts[0]
    if outage:
        rig.driver.run_until_idle()
        assert attempts.count(first_raw) == 1
        outage = False
        rig.restart()
        rig.driver.run_until_idle()
        assert attempts.count(first_raw) == 1
        rig.clock.advance(rig.briefs.period)
        rig.driver.run_until_idle()
        assert attempts.count(first_raw) == 2
    assert json.loads(first_raw)["operation"] == "REVOKE"


def test_interrupt_during_end_push_delivers_new_revoke(rig, example):
    from policy_harness.audit import trace

    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE state='VERIFY'"))
    obs, event = correction(rig, example, deliver=False)
    # The interrupt must fence this phase without changing the already-completed goal.
    rig.inbox.ingest("monitor.local", rig.task, obs)

    def interrupt():
        if rig.monitor.messages[-1].get("operation") == "END":
            rig.inbox.ingest("monitor.local", rig.task, event)

    rig.monitor.on_push = interrupt
    assert rig.driver.verify()
    rig.restart()
    rig.driver.run_until_idle()
    controls = [m for m in rig.monitor.messages if "operation" in m]
    assert [m["operation"] for m in controls] == ["END", "REVOKE"]
    assert controls[1]["command_seq"] > controls[0]["command_seq"]
    assert controls[1]["message_id"] != controls[0]["message_id"]
    superseded = [
        e
        for e in trace(rig.store, rig.task)
        if e["kind"] == "control_superseded"
        and e["data"].get("replacement") == "REVOKE"
    ]
    assert len(superseded) == 1
    rig.restart()
    rig.driver.run_until_idle()
    assert len([m for m in rig.monitor.messages if "operation" in m]) == 2


def test_ready_stop_after_verifier_end_precedes_next_control(rig):
    from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

    find = PlanNode(
        "find",
        "sim.locate_candidates",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/located@1",
    )
    rig.intent["predicate"] = find.effect
    rig.planner = FixedPlanner({1: PlanGraph((find,), find.id)})
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: len(rig.s0.activations) == 1)
    other = rig.api.submit_task(
        "operator", "other", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.until(lambda: len(rig.s0.activations) == 2)
    first = rig.store.one("SELECT eid FROM attempts WHERE task=?", (rig.task,))
    rig.s1.finish(first["eid"])
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM attempts WHERE task=? AND state='VERIFY'", (rig.task,)
        )
    )

    def stop_other():
        if rig.monitor.messages[-1].get("operation") == "END":
            rig.api.cancel_task("operator", other, "stop-other")

    rig.monitor.on_push = stop_other
    assert rig.driver.verify()
    assert rig.store.one("SELECT state FROM cancel_intents")[0] == "READY"
    assert rig.driver.step()
    assert len(rig.s1.cancel_keys) == 1
    assert [m["operation"] for m in rig.monitor.messages if "operation" in m] == ["END"]


def test_continuously_due_control_yields_to_ready_work(rig, monkeypatch, example):
    import json
    from copy import deepcopy

    from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

    from .test_ph_stream_interleavings import confirm, segment

    find = PlanNode(
        "find",
        "sim.locate_candidates",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/located@1",
    )
    rig.planner = FixedPlanner(
        {1: PlanGraph((find,), find.id), 2: PlanGraph((find,), find.id)}
    )
    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.intent["predicate"] = find.effect
    rig.start_frozen()
    rig.executor.send()

    # Separate the verifier’s camera from the still-active stop so its historical grants can settle.
    sensor = deepcopy(
        next(r for r in rig.s0.profile["resources"] if r["resource_id"] == "E")
    )
    sensor["resource_id"] = "camera.other"
    rig.s0.profile["resources"].append(sensor)
    rig.world.roles["camera"] = sensor["resource_id"]

    def submit(key):
        return rig.api.submit_task(
            "operator", key, rig.intent, body=rig.s0.body_ref["body_id"]
        ).task_id

    verify = submit("verifier")
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM attempts WHERE task=? AND eid IS NOT NULL", (verify,)
        )
    )
    rig.s1.finish(rig.store.one("SELECT eid FROM attempts WHERE task=?", (verify,))[0])
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM attempts WHERE task=? AND state='VERIFY'", (verify,)
        )
    )
    sender = submit("sender")
    assert rig.driver.plan() and rig.driver.plan()
    assert rig.executor.prepare(
        rig.store.one("SELECT * FROM tasks WHERE task=?", (sender,)), find
    )
    gap = submit("gap")
    cp = rig.inbox.open_gap(gap, "monitor.local", rig.monitor.boot, 3, 3)
    segment(rig, gap, example)
    confirm(rig, gap)
    rig.api.cancel_task("operator", rig.task, "stop")
    attempts = []

    push = rig.monitor.push

    def control_outage(raw):
        if "operation" in json.loads(raw):
            attempts.append(raw)
            raise OSError("control offline")
        push(raw)

    monkeypatch.setattr(rig.monitor, "push", control_outage)
    before = len(rig.s1.calls)
    for _ in range(40):
        rig.clock.advance(rig.briefs.period + 1)
        rig.driver.step()
    ops = [r.op for r in rig.s1.calls[before:]]
    assert (
        ops.count("cancelExecution") == 1
        and "getExecution" in ops
        and len(attempts) > 1
    )
    assert (
        rig.store.one("SELECT state FROM attempts WHERE task=?", (verify,))[0]
        == "CLOSED"
    )
    assert (
        rig.store.one("SELECT state FROM attempts WHERE task=?", (sender,))[0]
        == "DISPATCHED"
    )
    assert (
        rig.store.one("SELECT state FROM resync_checkpoints WHERE id=?", (cp,))[0]
        == "ACTIVE"
    )


def test_reserved_turn_posts_stop_for_new_handle(rig, monkeypatch):
    from contextlib import closing

    from policy_harness.api import CoreAPI
    from policy_harness.store import Store

    rig.start_frozen()
    other = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    assert rig.driver.plan() and rig.driver.plan()
    assert rig.executor.prepare(
        rig.store.one("SELECT * FROM tasks WHERE task=?", (other,)),
        rig.planner.graphs[1].nodes[0],
    )

    # Cancel after the handoff commits, before the create response supplies the handle.
    def cancel(point):
        if point == "after_send_intent":
            with closing(Store.open(rig.path)) as store:
                CoreAPI(store, contracts=rig.contracts).cancel_task(
                    "operator", rig.task, "first"
                )

    rig.executor.cut = cancel
    assert rig.executor.send()
    rig.api.cancel_task("operator", other, "second")
    assert not rig.store.one("SELECT 1 FROM cancel_intents")
    order = []
    push, exchange = rig.monitor.push, rig.s1.exchange

    def delivered(raw):
        order.append("control")
        push(raw)

    def posted(req):
        if req.op == "cancelExecution":
            order.append("stop")
        return exchange(req)

    monkeypatch.setattr(rig.monitor, "push", delivered)
    monkeypatch.setattr(rig.s1, "exchange", posted)
    for _ in range(3):
        rig.driver.step()
    assert order[:2] in (["control", "stop"], ["stop", "control"])
    assert order.count("stop") == 1
