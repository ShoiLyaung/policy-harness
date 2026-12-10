import pytest


def test_briefs_restart_reconciles_first(rig):
    from policy_harness.audit import trace
    from policy_harness.s1.port import RawReply

    task = rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: len(rig.monitor.messages) >= 2)
    first = rig.monitor.messages[0]
    offset = len(rig.monitor.messages)
    last = trace(rig.store, task)[-1]["seq"]
    rig.clock.advance(20_000_000)
    rig.s1.faults["lookupInvocation"].append(
        ("before", RawReply(404, "application/json", b"{}"))
    )
    rig.restart()
    rig.driver.run_until_idle()
    assert len(rig.monitor.messages) == offset
    rig.until(lambda: len(rig.monitor.messages) > offset)
    records = [r for r in trace(rig.store, task) if r["seq"] > last]
    kinds = [r["kind"] for r in records]
    assert (
        kinds.index("lookup_read")
        < kinds.index("execution_read")
        < kinds.index("brief_delivery")
    )
    refresh = rig.monitor.messages[-1]
    assert refresh["producer"]["boot_id"] == first["producer"]["boot_id"]
    assert (
        refresh["brief_id"] == first["brief_id"]
        and refresh["content_digest"] == first["content_digest"]
    )


def test_sequences_follow_delivery_order_across_tasks(rig):
    rig.start_frozen()
    with rig.store.transaction() as tx:
        tx.db.execute(
            "INSERT INTO node_fences VALUES(?,1,'pick','hold','REEVALUATE')",
            (rig.task,),
        )
    other = rig.api.submit_task(
        "operator", "other", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.until(lambda: rig.api.query_task("operator", other)["state"] == "SUCCESS")
    rig.restart()
    with rig.store.transaction() as tx:
        tx.db.execute("DELETE FROM node_fences WHERE task=?", (rig.task,))
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    seq = [m["producer"]["sequence"] for m in rig.monitor.messages]
    assert len(seq) >= 4 and seq == sorted(set(seq))


@pytest.mark.parametrize("fault", ["stale", "future", "incomplete", "epoch"])
def test_restart_rejects_unusable_live_evidence(rig, monkeypatch, fault):
    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.dispatch.send()
    rig.restart()
    rig.clock.advance(300_000_000)
    snapshot = rig.s0.snapshot

    def unusable():
        value = snapshot()
        if fault == "incomplete":
            value["resources"] = [
                r for r in value["resources"] if r["resource_id"] != "E"
            ]
        elif fault == "epoch":
            value["protection_epoch"] += 1
        else:
            value["captured_at"]["t"] = str(
                int(value["captured_at"]["t"])
                + (-300_000_000 if fault == "stale" else 1)
            )
        return value

    with monkeypatch.context() as damaged:
        damaged.setattr(rig.s0, "snapshot", unusable)
        rig.driver.run_until_idle()
        if fault == "epoch":
            assert [m.get("operation") for m in rig.monitor.messages] == [
                None,
                "REVOKE",
            ]
            return
        assert rig.store.one("SELECT 1 FROM resume_checks")
        assert [m.get("operation") for m in rig.monitor.messages] == [None]
    rig.until(lambda: len(rig.monitor.messages) > 1)
    assert rig.monitor.messages[-1]["phase"]["execution_id"]


@pytest.mark.parametrize(
    "withdrawn", [False, True], ids=["invalid-plan", "withdrawn-sibling"]
)
def test_restart_keeps_blocked_tasks_running_sibling_live(rig, withdrawn):
    from dataclasses import replace

    from policy_harness.plan import FixedPlanner, PlanGraph

    live = rig.planner.graphs[1].nodes[0]
    sibling = replace(live, id="sibling", params=live.params if withdrawn else {})
    rig.planner = FixedPlanner({1: PlanGraph((live, sibling), sibling.id)})
    rig.s1.auto_finish = False
    rig.start_frozen()
    if withdrawn:
        task = rig.store.one("SELECT * FROM tasks")
        assert rig.dispatch.prepare(task, sibling)
        assert rig.dispatch.send() and rig.dispatch.send()
    else:
        rig.driver.run_until_idle()
    state = rig.store.one("SELECT state FROM nodes WHERE node='sibling'")[0]
    assert state == ("REOBSERVE" if withdrawn else "BLOCKED")
    a = rig.store.one("SELECT * FROM attempts WHERE node=?", (live.id,))
    assert rig.s1.executions[a["eid"]]["state"] == "RUNNING"
    rig.restart()
    start = len(rig.s1.calls)
    for cycle in range(2):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.run_until_idle()
        ops = [r.op for r in rig.s1.calls[start:]]
        assert ops == (
            ["lookupInvocation", "getExecution"] if cycle == 0 else ["getExecution"]
        )
        start = len(rig.s1.calls)
        msg = rig.monitor.messages[-1]
        assert (
            msg["phase"]["execution_id"] == a["eid"]
            and int(msg["sent_at"]["t"]) == rig.clock.now().t
        )
    controls = [
        (m["phase"]["plan_node_id"], m["operation"])
        for m in rig.monitor.messages
        if "operation" in m
    ]
    assert controls == ([("sibling", "REVOKE")] if withdrawn else [])


def test_unavailable_live_get_defers_refresh_and_poll(rig, monkeypatch):
    from policy_harness.model import stamp

    rig.s1.auto_finish = False
    a = rig.start_frozen()
    rig.dispatch.send()
    with monkeypatch.context() as offline:
        offline.setattr(
            rig.s0,
            "snapshot",
            lambda: {
                "availability": "UNAVAILABLE",
                "reason_code": "controller/offline",
                "checked_at": stamp(rig.clock.now()),
            },
        )
        assert rig.lanes.run("core.poll")
        assert rig.store.one("SELECT poll_at FROM attempts")[0] > rig.clock.now().t
        assert rig.store.one("SELECT inv FROM resume_checks")[0] == a["inv"]
        rig.clock.advance(rig.briefs.period)
        assert not rig.lanes.run("core.poll") and not rig.briefs.tick()
    rig.clock.advance(rig.settings.poll_ns)
    assert rig.lanes.run("core.poll") and rig.briefs.tick()
    assert rig.monitor.messages[-1]["phase"]["invocation_id"] == a["inv"]


@pytest.mark.parametrize(
    "repeat_snapshot", [False, True], ids=["later-sample", "identical-newer-sample"]
)
def test_delayed_available_get_preserves_newer_unavailable_sample(
    rig, monkeypatch, repeat_snapshot
):
    import json

    from policy_harness.model import stamp

    rig.s1.auto_finish = False
    a = rig.start_frozen()
    rig.dispatch.send()
    # Different reads may return identical evidence, particularly at one clock tick.
    unavailable = {
        "availability": "UNAVAILABLE",
        "reason_code": "controller/offline",
        "checked_at": stamp(rig.clock.now()),
    }
    with monkeypatch.context() as initial:
        if repeat_snapshot:
            initial.setattr(rig.s0, "snapshot", lambda: unavailable)
        assert rig.lanes.run("core.poll")
    rig.clock.advance(rig.settings.poll_ns)
    exchange = rig.s1.exchange

    def delayed(req):
        reply = exchange(req)
        if req.op == "getExecution":
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            rig.clock.advance(1)
            with monkeypatch.context() as offline:
                offline.setattr(rig.s0, "snapshot", lambda: unavailable)
                assert rig.lanes.run("core.poll")
            assert rig.store.one("SELECT inv FROM resume_checks")[0] == a["inv"]
        return reply

    monkeypatch.setattr(rig.s1, "exchange", delayed)
    assert rig.lanes.run("core.poll")
    snapshot = json.loads(rig.store.one("SELECT payload FROM body_snapshots")[0])
    assert snapshot["availability"] == "UNAVAILABLE"
    assert rig.store.one("SELECT inv FROM resume_checks")[0] == a["inv"]
    assert not rig.briefs.tick()
    rig.clock.advance(rig.settings.poll_ns)
    assert rig.lanes.run("core.poll") and rig.briefs.tick()

    # Reverse the completion order: an older AVAILABLE read commits while a new
    # UNAVAILABLE request is in flight. The ambiguity must also suspend refresh.
    rig.clock.advance(rig.settings.poll_ns)
    issued = rig.store.one("SELECT * FROM attempts")
    older = rig.client.execution(issued["eid"])

    def complete_older(req):
        with monkeypatch.context() as offline:
            offline.setattr(rig.s0, "snapshot", lambda: unavailable)
            newer_reply = exchange(req)
        with rig.store.transaction() as tx:
            assert tx.apply_execution(issued, older)
        return newer_reply

    monkeypatch.setattr(rig.s1, "exchange", complete_older)
    assert rig.lanes.run("core.poll")
    assert rig.store.one("SELECT inv FROM resume_checks")[0] == a["inv"]
    assert not rig.briefs.tick()


@pytest.mark.parametrize(
    "uptime", [0, 30 * 24 * 3600 * 1_000_000_000], ids=["same-ticks", "30-days"]
)
def test_control_retry_survives_clock_domain_change(rig, monkeypatch, uptime):
    from policy_harness.runtime import ManualClock, Stamp

    rig.clock.advance(uptime)
    rig.start_frozen()
    rig.api.cancel_task("operator", rig.task, "stop")
    sent = []

    def offline(raw):
        sent.append(raw)
        raise OSError("offline")

    monkeypatch.setattr(rig.monitor, "push", offline)
    assert rig.briefs.revoke_frozen()
    assert len(sent) == 1
    rig.clock = ManualClock(Stamp(0, "rebooted"))
    rig.restart()
    monkeypatch.setattr(rig.monitor, "push", sent.append)
    rig.driver.run_until_idle()
    assert sent == [sent[0], sent[0]]
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
