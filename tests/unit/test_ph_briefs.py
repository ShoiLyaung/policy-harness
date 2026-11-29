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
