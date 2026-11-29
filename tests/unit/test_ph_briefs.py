import pytest
from policy_harness.canonical import brief_content_digest


def test_briefs_refresh_handle_and_end(rig):
    r = rig
    while not r.provider.activations:
        assert r.driver.step()
    r.provider.auto_finish = False
    initial = r.monitor.messages[0]
    r.clock.advance(r.executor.briefs.period_ns)
    assert r.driver.step() and r.driver.step()
    refresh = r.monitor.messages[-1]
    assert refresh["phase"]["execution_id"] and refresh["sent_at"] != initial["sent_at"]
    assert (
        initial["content_digest"]
        == refresh["content_digest"]
        == brief_content_digest(refresh)
    )
    r.provider.auto_finish = True
    r.clock.advance(10_000_000)
    r.driver.run_until_idle()
    assert r.monitor.messages[-1]["operation"] == "END"


def test_briefs_restart_requires_d8_and_live_execution(rig):
    from .test_ph_crash_matrix import restart

    r = rig
    r.provider.auto_finish = False
    while not r.provider.activations:
        r.driver.step()
    initial = r.monitor.messages[-1]
    restart(r)
    r.executor.briefs.boot = "core.restarted"
    r.clock.advance(r.executor.briefs.period_ns)
    r.provider.inject("lookupInvocation", "before", 503)
    assert r.driver.step()
    assert len(r.monitor.messages) == 1
    r.clock.advance(10_000_000)
    assert r.driver.step() and r.driver.step() and r.driver.step()
    assert r.provider.calls[-2:] == ["lookupInvocation", "getExecution"]
    refresh = r.monitor.messages[-1]
    assert refresh["phase"]["execution_id"]
    assert (
        refresh["brief_id"] == initial["brief_id"]
        and refresh["producer"]["boot_id"] == initial["producer"]["boot_id"]
    )


def test_briefs_restart_finishes_ended_phase(rig):
    import pytest

    from .test_ph_crash_matrix import SimulatedCrash, restart

    r = rig

    def cut(p):
        if p == "after_terminal_commit":
            raise SimulatedCrash

    r.executor.crash = cut
    with pytest.raises(SimulatedCrash):
        r.driver.run_until_idle()
    restart(r)
    r.driver.run_until_idle()
    assert [m.get("operation") for m in r.monitor.messages] == [None, "END"]


@pytest.mark.parametrize("slow_boundary", ["first_push", "send_intent_commit"])
def test_first_push_time_and_lease_recheck(rig, slow_boundary):
    import json

    from .test_ph_reconcile import frozen

    r = rig
    r.executor.briefs.lease_ns = 10
    row = frozen(r)
    original = json.loads(row["brief"])
    r.clock.advance(50)
    push = r.monitor.push

    def delay_once(raw):
        push(raw)
        if slow_boundary == "first_push" and len(r.monitor.messages) == 1:
            r.clock.advance(20)

    if slow_boundary == "send_intent_commit":
        r.executor.crash = lambda point: (
            r.clock.advance(20) if point == "after_send_intent" else None
        )
    r.monitor.push = delay_once
    r.driver.step()
    first, second = r.monitor.messages
    assert first["sent_at"]["t"] == original["issued_at"]["t"] + 50
    assert second["sent_at"]["t"] == r.clock.now().t < second["valid_until"]["t"]
    for msg in (first, second):
        for k in ("brief_id", "issued_at", "command_seq", "content_digest"):
            assert msg[k] == original[k]
    assert r.provider.activations == 1


def test_sequences_follow_delivery_order_across_tasks(rig):
    from .test_ph_crash_matrix import restart
    from .test_ph_reconcile import frozen

    r = rig
    frozen(r)
    with r.store.transaction():
        r.store.db.execute("UPDATE tasks SET state='FENCED' WHERE id=?", (r.task,))
    second = r.api.submit_task("user", "second", r.intent).task_id
    r.driver.run_until_idle()
    assert r.store.task(second)["state"] == "SUCCESS"
    restart(r)
    with r.store.transaction():
        r.store.db.execute("UPDATE tasks SET state='ACTIVE' WHERE id=?", (r.task,))
    r.driver.run_until_idle()
    seq = [m["producer"]["sequence"] for m in r.monitor.messages]
    assert len(seq) >= 4 and seq == sorted(set(seq))


@pytest.mark.parametrize("fault", ["stale", "future", "incomplete", "epoch"])
def test_restart_rejects_unusable_live_evidence(rig, monkeypatch, fault):
    from .test_ph_crash_matrix import restart

    r = rig
    r.provider.auto_finish = False
    while not r.provider.activations:
        r.driver.step()
    restart(r)
    r.clock.advance(300_000_000)
    evidence = r.s0.evidence()
    if fault == "stale":
        evidence["captured_at"]["t"] -= 300_000_000
    elif fault == "future":
        evidence["captured_at"]["t"] += 1
    elif fault == "epoch":
        evidence["protection_epoch"] += 1
    else:
        evidence["resources"] = [
            x for x in evidence["resources"] if x["resource_id"] != "E"
        ]
    monkeypatch.setattr(r.s0, "evidence", lambda: evidence)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
    assert [x.get("operation") for x in r.monitor.messages] == [None, "REVOKE"]


def test_restart_keeps_blocked_tasks_running_sibling_live(rig_factory):
    from dataclasses import replace

    from policy_harness.plan import PlanGraph, PlanNode

    from .test_ph_crash_matrix import restart

    live = PlanNode(
        "live",
        "sim.locate_candidates",
        "sim/find@1",
        {"target_id": "cup.red", "destination_id": "shelf"},
    )
    bad = replace(live, id="bad", params={})
    r = rig_factory(lambda _: {"primary": PlanGraph((live, bad), "bad", "sim/find@1")})
    r.provider.auto_finish = False
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
    a = r.store.db.execute("SELECT * FROM attempts WHERE node='live'").fetchone()
    assert r.provider.executions[a["execution"]]["state"] == "RUNNING"
    restart(r)
    r.clock.advance(r.executor.briefs.period_ns)
    start = len(r.provider.calls)
    r.driver.run_until_idle()
    assert not any(
        m.get("operation") == "REVOKE" and m["phase"]["invocation_id"] == a["inv"]
        for m in r.monitor.messages
    )
    assert r.provider.calls[start : start + 2] == ["lookupInvocation", "getExecution"]
    assert "cancelExecution" not in r.provider.calls
    assert r.monitor.messages[-1]["phase"]["execution_id"] == a["execution"]
    assert r.monitor.messages[-1]["sent_at"]["t"] == r.clock.now().t
    assert r.store.task(r.task)["state"] == "BLOCKED"
    # Once recovery is over, ordinary polling and refreshing must continue too.
    boundary = len(r.provider.calls)
    r.clock.advance(r.executor.briefs.period_ns)
    r.driver.run_until_idle()
    assert r.provider.calls[boundary:] == ["getExecution"]
    assert r.monitor.messages[-1]["phase"]["invocation_id"] == a["inv"]
    assert r.monitor.messages[-1]["sent_at"]["t"] == r.clock.now().t


def test_restart_delivers_only_withdrawn_siblings_control(rig_factory):
    from dataclasses import replace

    from policy_harness.plan import PlanGraph, PlanNode

    from .test_ph_crash_matrix import restart
    from .test_ph_reconcile import frozen

    live = PlanNode(
        "live",
        "sim.locate_candidates",
        "sim/find@1",
        {"target_id": "cup.red", "destination_id": "shelf"},
    )
    sibling = replace(live, id="second")
    r = rig_factory(
        lambda _: {"primary": PlanGraph((live, sibling), "second", "sim/find@1")}
    )
    r.provider.auto_finish = False
    first = frozen(r)
    r.executor.prepare(r.store.task(r.task), sibling)
    second = r.store.db.execute("SELECT * FROM attempts WHERE node='second'").fetchone()
    r.executor.send(first)
    r.executor.send(second)
    assert r.store.task(r.task)["state"] == "BLOCKED"
    assert (
        r.store.db.execute(
            "SELECT state FROM attempts WHERE inv=?", (second["inv"],)
        ).fetchone()[0]
        == "WITHDRAWN"
    )
    restart(r)
    r.clock.advance(r.executor.briefs.period_ns)
    r.driver.run_until_idle()
    assert [
        (m["phase"]["invocation_id"], m["operation"])
        for m in r.monitor.messages
        if "operation" in m
    ] == [(second["inv"], "REVOKE")]
    assert r.monitor.messages[-1]["phase"]["execution_id"] == "exec." + first["inv"]
