import json

import pytest
from policy_harness.audit import trace

from ..scenario.correction import correction, start_red
from ..scenario.vectors import check


def test_scn_a02_retreat(rig, scenarios_dir, example):
    case = start_red(rig, scenarios_dir)
    correction(rig, example)
    rig.until(lambda: rig.api.query_task("operator", rig.task)["goal_revision"] == 2)
    rig.s1.auto_finish = True
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    records = trace(rig.store, rig.task)
    sends = [r["data"] for r in records if r["kind"] == "create_send"]
    assert [s["plan_node_id"] for s in sends] == [
        "red",
        "retreat",
        "new",
        "blue_carry",
        "blue_stage",
        "blue_release",
    ]
    assert all(
        s["goal_revision"] == 2
        and "cup.red" in [f["entity_id"] for f in s["forbidden_targets"]]
        for s in sends[1:]
    )
    assert rig.world.location == {"cup.blue": "shelf"}
    assert next(r["seq"] for r in records if r["kind"] == "reconciled") < next(
        r["seq"]
        for r in records
        if r["kind"] == "create_send" and r["data"]["goal_revision"] == 2
    )
    assert all(
        r["data"]["goal_revision"] == 2
        for r in records
        if r["kind"] == "verification" and r["data"]["verdict"] == "SUCCESS"
    )
    assert (
        case["verification_boundaries"]["terminal_success"] == sends[-1]["plan_node_id"]
    )


@pytest.mark.parametrize(
    ("publish", "status"), [(False, "CAPABILITY_UNAVAILABLE"), (True, "UNAUTHORIZED")]
)
def test_scn_a02_restore(rig, scenarios_dir, example, publish, status):
    case = start_red(rig, scenarios_dir)
    if not publish:
        del rig.cards["sim.safe_putback_unknown_payload"]
        assert rig.registry.refresh(rig.client)
    rig.world.held = "unknown"
    correction(rig, example)

    def blocked():
        nodes = rig.api.query_task("operator", rig.task)["nodes"]
        return next((n["gap"] for n in nodes if n["id"] == "restore"), None)

    rig.until(blocked)
    assert blocked()["status"] == status
    assert case["authorization"]["scope_branches"][1]["status"] == "当前本体未授权"
    assert not any(s["phase"]["goal_revision"] == 2 for s in rig.monitor.messages)
    assert len(rig.s0.activations) == 1


@pytest.mark.parametrize("frozen", [True, False])
def test_scn_f02a_resync_checkpoint(rig, scenarios_dir, example, frozen):
    case = start_red(rig, scenarios_dir, frozen=frozen)
    correction(rig, example, deliver=False)
    rig.monitor.retention = 1
    later = example("observation.utterance-new-request")
    rig.monitor.publish(rig.task, later, deliver=False)
    retained = rig.monitor.replay(0)
    first = retained[0][2]["producer"]["sequence"]
    cp = rig.inbox.open_gap(
        rig.task, "monitor.local", rig.monitor.boot, first, rig.monitor.sequence
    )
    assert rig.store.one("SELECT frozen FROM outbox")[0]
    authority = rig.inputs.records.pop((rig.task, "operator", 1))
    for record in retained:
        rig.inbox.ingest(*record)
    rig.restart()
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM resync_checkpoints")[0] == "OPEN"
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 1
    rig.inputs.records[(rig.task, "operator", 1)] = authority
    rig.until(
        lambda: (
            rig.store.one("SELECT state FROM resync_checkpoints WHERE id=?", (cp,))[0]
            == "ACTIVE"
        )
    )
    point = rig.store.one("SELECT * FROM resync_checkpoints")
    assert (
        point["old_cursor"] == 0 and point["baseline"] == 2 and point["processed"] == 3
    )
    assert authority.observation in json.loads(point["evidence"])
    assert rig.store.one("SELECT seq FROM producer_cursors")[0] == 0
    records = trace(rig.store, rig.task)
    confirmed = [
        (r["seq"], {"意图状态": "已确认"})
        for r in records
        if r["kind"] == "intent_confirmed"
        and r["data"]["observation"] == authority.observation
    ]
    resume = [
        (r["seq"], {"恢复状态": "允许新修订派发"})
        for r in records
        if r["kind"] == "resync_resumed" and r["data"]["checkpoint"] == cp
    ]
    check(case, "F02a", {"confirmed": confirmed, "resume": resume})
    rig.inbox.ingest(*retained[0])
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 2


def test_scn_f02b_quarantine(rig, scenarios_dir, example):
    case = start_red(rig, scenarios_dir)
    rig.s1.cancel_finish = False
    correction(rig, example)
    rig.until(lambda: bool(rig.s1.cancel_keys))
    eid = next(iter(rig.s1.executions))
    rig.s1.finish(eid, "FAILED", ("RA", "RH"))
    rig.until(lambda: rig.store.one("SELECT 1 FROM resource_fences WHERE rid='RH'"))
    # A live empty grant list and stable measurements alone cannot clear the fault.
    rig.s0.protected.clear()
    rig.clock.advance(20_000_000)
    rig.driver.run_until_idle()
    assert {r["rid"] for r in rig.store.rows("SELECT * FROM resource_fences")} == {
        "RA",
        "RH",
    }
    rig.s0.clear(eid, ["RA"])
    rig.until(lambda: not rig.store.one("SELECT 1 FROM resource_fences WHERE rid='RA'"))
    assert rig.store.one("SELECT cause FROM resource_fences WHERE rid='RH'")[0] == eid
    good = rig.s0.clear(eid, ["RH"])
    rig.s0.clearances[-1] = {**good, "record_ref": "tampered"}
    rig.clock.advance(20_000_000)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='RH'")
    rig.s0.clearances[-1] = good
    rig.s1.auto_finish = True
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    trace_rows = trace(rig.store, rig.task)
    faults = [
        (r["seq"], r["data"])
        for r in trace_rows
        if r["kind"] == "execution_read" and r["data"]["state"] == "FAILED"
    ]
    pend = [
        (r["seq"], r["data"])
        for r in trace_rows
        if r["kind"] == "execution_read" and r["data"]["state"] == "STOPPING"
    ]
    fences = [
        (r["seq"], {"处置": "仍隔离"})
        for r in trace_rows
        if r["kind"] == "resource_quarantined" and r["data"]["resource_id"] == "RH"
    ]
    clear = [
        (r["seq"], {"依据": "匹配原故障和资源的 S0 恢复凭据"})
        for r in trace_rows
        if r["kind"] == "recovery_verified" and r["data"]["resource_id"] == "RH"
    ]
    reuses = [
        (r["seq"], {"资源": "RH"})
        for r in trace_rows
        if r["kind"] == "admission"
        and r["data"]["status"] == "ADMITTED"
        and (i := rig.s1.inputs[r["data"]["invocation_id"]])["goal_revision"] == 2
        and any(b["resource_id"] == "RH" for b in i["bindings"])
    ]
    check(
        case,
        "F02b",
        {
            "pending": pend,
            "fault": faults,
            "fence": fences,
            "cleared": clear,
            "reuse": reuses,
            "s0_stop": [(0, rig.s0.history("s0.record." + eid))],
        },
    )


def test_scn_a02_late_red_success(rig, scenarios_dir, example):
    start_red(rig, scenarios_dir)
    eid = next(iter(rig.s1.executions))
    rig.s1.finish(eid)
    correction(rig, example)
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM attempts WHERE eid=? AND state='CLOSED'", (eid,)
        )
    )
    assert rig.s1.executions[eid]["state"] == "SUCCEEDED"
    assert rig.s1.executions[eid]["cancel"]["state"] == "TOO_LATE"
    records = trace(rig.store, rig.task)
    assert any(
        r["kind"] == "execution_read" and r["data"]["state"] == "SUCCEEDED"
        for r in records
    )
    assert not any(
        r["kind"] == "verification"
        and r["data"]["goal_revision"] == 2
        and r["data"]["subject_ref"]["id"] == eid
        for r in records
    )
    assert rig.api.query_task("operator", rig.task)["state"] != "SUCCESS"


def test_scn_f02c_live_refresh(rig, scenarios_dir, example):
    from policy_harness.canonical import brief_content_digest, jcs_bytes

    case = start_red(rig, scenarios_dir)
    red = rig.monitor.messages[0]
    correction(rig, example)
    rig.s1.auto_finish = True
    rig.until(lambda: any(i["plan_node_id"] == "new" for i in rig.s1.inputs.values()))
    rig.s1.auto_finish = False
    blue = next(m for m in rig.monitor.messages if m["phase"]["plan_node_id"] == "new")
    assert [
        m.get("operation")
        for m in rig.monitor.messages
        if m["brief_id"] == red["brief_id"]
    ].count("REVOKE") == 1
    # The old boot's watermark and local offline audit are Monitor-owned inputs.
    rig.monitor.watermark = int(blue["issued_at"]["t"]) + 1
    rig.clock.advance(4_000_000)
    rig.monitor.reboot(rig.clock.now().t)
    rig.monitor.receive_local(jcs_bytes(red))
    offset = len(rig.monitor.messages)
    rig.until(lambda: len(rig.monitor.messages) > offset)
    fresh = rig.monitor.messages[-1]
    rig.contracts.validate("./schemas/monitoring-brief.schema.json", fresh)
    assert fresh["brief_id"] == blue["brief_id"] and fresh[
        "content_digest"
    ] == brief_content_digest(blue) == brief_content_digest(fresh)
    assert all(
        fresh[k] == blue[k]
        for k in ("issued_at", "command_seq", "authority_generation")
    )
    assert fresh["producer"]["sequence"] > blue["producer"]["sequence"]
    assert int(fresh["sent_at"]["t"]) > int(blue["sent_at"]["t"]) and int(
        fresh["valid_until"]["t"]
    ) > int(blue["valid_until"]["t"])
    assert (
        fresh["phase"]["execution_id"]
        == rig.s1.ledger[blue["phase"]["invocation_id"]]["execution_id"]
    )
    labels = check(case, "F02c", rig.monitor.local_audit)
    assert set(labels.values()) == {"M1 不验证"}
    rig.s1.auto_finish = True
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    assert all(
        m["phase"]["invocation_id"] != red["phase"]["invocation_id"]
        for m in rig.monitor.messages[offset:]
    )


def test_revision_two_cancel_excludes_revision_one_outcome(rig, scenarios_dir, example):
    from ..fakes.faults import lost

    start_red(rig, scenarios_dir)
    red = next(iter(rig.s1.executions))
    correction(rig, example)
    rig.until(
        lambda: rig.store.one("SELECT 1 FROM attempts WHERE eid IS NOT NULL AND rev=2")
    )
    blue = rig.store.one("SELECT eid FROM attempts WHERE rev=2")[0]
    rig.s1.finish(blue)
    rig.api.cancel_task("operator", rig.task, "new-revision-stop")
    rig.s1.faults["cancelExecution"].append(("before", lost()))
    rig.driver.run_until_idle()
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert rig.s1.executions[red]["cancel"]["state"] == "COMPLETED"
    expected = {
        "revision": 2,
        "state": "CANCEL_NOT_APPLIED",
        "outcomes": ["NOT_APPLIED"],
    }
    assert rig.api.query_task("operator", rig.task)["state"] == expected["state"]
    audit = trace(rig.store, rig.task)
    assert any(
        e["kind"] == "execution_read" and e["data"]["execution_id"] == red
        for e in audit
    )
    assert [e["data"] for e in audit if e["kind"] == "cancel_finalized"][-1] == expected
    with rig.store.transaction() as tx:
        tx.db.execute(
            "UPDATE tasks SET state='CANCEL_PARTIALLY_APPLIED' WHERE task=?",
            (rig.task,),
        )
    rig.restart()
    assert rig.api.query_task("operator", rig.task)["state"] == expected["state"]
    assert [
        e["data"] for e in trace(rig.store, rig.task) if e["kind"] == "cancel_finalized"
    ][-1] == expected
