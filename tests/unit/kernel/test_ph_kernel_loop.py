import json
from dataclasses import replace

import pytest
from policy_harness.binding import StaticBinding
from policy_harness.model import RevisionPending
from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode
from policy_harness.runtime import Settings


@pytest.fixture
def rig_config():
    # Allow a fresh sample after three inconclusive rechecks in the dependency test.
    return Settings(unknown_reverifies=4)


def test_single_pick_commits_node_and_goal(rig):
    assert not rig.store.assembly.modules
    assert isinstance(rig.dispatch.binding, StaticBinding)
    attempt = rig.start_frozen()
    key, payload = rig.store.one("SELECT key,payload FROM outbox")
    invocation = json.loads(payload)
    assert [target["entity_id"] for target in invocation["targets"]] == ["cup.red"]
    assert [target["entity_id"] for target in invocation["forbidden_targets"]] == [
        "cup.blue"
    ]
    assert not any(call.op == "createExecution" for call in rig.s1.calls)
    assert not rig.s0.activations

    rig.until(lambda: rig.store.one("SELECT state FROM attempts")[0] == "VERIFY")
    creates = [call for call in rig.s1.calls if call.op == "createExecution"]
    assert [(call.headers["idempotency-key"], call.body) for call in creates] == [
        (key, payload)
    ]
    assert rig.s0.activations == [attempt["inv"]]
    latest = rig.store.one("SELECT * FROM attempts")
    assert any(
        call.op == "getExecution" and call.path["id"] == latest["eid"]
        for call in rig.s1.calls
    )
    assert rig.store.execution(latest)["state"] == "SUCCEEDED"
    before = rig.api.query_task("operator", rig.task)
    assert (before["nodes"][0]["state"], before["state"]) == ("WAIT", "ACTIVE")
    assert rig.driver.step()
    after = rig.api.query_task("operator", rig.task)
    assert (after["nodes"][0]["state"], after["state"]) == ("SUCCESS", "SUCCESS")
    assert [v["subject_ref"] for v in after["effects"]] == [
        {"kind": "EXECUTION", "id": latest["eid"]},
        {"kind": "TASK_REVISION", "id": rig.task},
    ]
    checks = dict.fromkeys(
        ("accepted", "terminated", "effect_holds", "intent_satisfied"), "TRUE"
    )
    for report in after["effects"]:
        assert report["verdict"] == "SUCCESS" and report["checks"] == checks
        refs = report["predicates"][0]["evidence_refs"]
        assert refs and all(
            rig.store.one(
                "SELECT 1 FROM observations WHERE task=? AND rev=1 AND id=?",
                (rig.task, ref),
            )
            for ref in refs
        )


def test_dependent_node_waits_for_verified_effect(rig):
    locate = PlanNode(
        "locate",
        "sim.locate_candidates",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/located@1",
    )
    pick = replace(rig.planner.graphs[1].nodes[0], depends=(locate.id,))
    rig.planner = FixedPlanner({1: PlanGraph((locate, pick), pick.id)})
    rig.world.occluded = True
    task = rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM verifications"))
    for _ in range(3):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.run_until_idle()
        assert not rig.store.one("SELECT inv FROM attempts WHERE node=?", (pick.id,))
    first = rig.api.query_task("operator", task)["effects"]
    assert len(first) >= 2 and all(
        r["checks"]["effect_holds"] == "UNKNOWN" for r in first
    )
    rig.world.occluded = False
    rig.clock.advance(rig.settings.poll_ns)
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    rig.driver.run_until_idle()
    assert [rig.s1.inputs[i]["plan_node_id"] for i in rig.s0.activations] == [
        locate.id,
        pick.id,
    ]
    state = rig.api.query_task("operator", task)
    assert [(node["id"], node["state"]) for node in state["nodes"]] == [
        (locate.id, "SUCCESS"),
        (pick.id, "SUCCESS"),
    ]
    goals = [
        report
        for report in state["effects"]
        if report["subject_ref"]["kind"] == "TASK_REVISION"
    ]
    assert [report["verdict"] for report in goals] == ["SUCCESS"]


def test_submit_idempotency_and_revision_cursor(rig):
    task = rig.start()
    ids = rig.store.one("SELECT count(*) FROM id_allocations")[0]
    assert rig.start() == task
    with pytest.raises(ValueError, match="conflict"):
        rig.api.submit_task(
            "operator",
            "request",
            {**rig.intent, "predicate": "sim/located@1"},
            body=rig.s0.body_ref["body_id"],
        )
    assert rig.store.one("SELECT count(*) FROM tasks")[0] == 1
    assert rig.store.one("SELECT count(*) FROM id_allocations")[0] == ids
    with pytest.raises(PermissionError):
        rig.api.query_task("someone_else", task)
    with pytest.raises(PermissionError):
        rig.api.stream_task_events("someone_else", task)
    assert rig.api.query_task("operator", task, min_revision=2) == RevisionPending(1)
    with rig.harness.open_api_connection() as reader:
        events, cursor = reader.stream_task_events("operator", task)
        assert [event["kind"] for event in events] == ["task_accepted"]
        assert cursor == events[-1]["id"]
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    with rig.harness.open_api_connection() as reader:
        page, end = reader.stream_task_events("operator", task, cursor)
        positions = [cursor, *(event["id"] for event in page)]
        assert positions == sorted(set(positions)) and end == positions[-1] > cursor
        assert reader.stream_task_events("operator", task, end) == ([], end)


def test_admission_rejection_verifies_invocation(rig, monkeypatch):
    attempt = rig.start_frozen()
    key = rig.store.one("SELECT key FROM outbox")[0]
    monkeypatch.setattr(rig.s0, "activate", lambda inv, eid: False)
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "FAILED")
    rig.driver.run_until_idle()
    state = rig.api.query_task("operator", rig.task)
    assert (state["goal_revision"], state["reason"]) == (2, "planner_halted")
    assert [r[0] for r in rig.store.rows("SELECT state FROM nodes WHERE rev=1")] == [
        "FAILED"
    ]
    (raw,) = rig.store.rows("SELECT payload FROM verifications WHERE rev=1")
    report = json.loads(raw[0])
    assert report["subject_ref"] == {"kind": "INVOCATION", "id": attempt["inv"]}
    assert report["verdict"] == "FAILED" and report["checks"]["accepted"] == "FALSE"
    assert [(a["inv"], a["admission"]) for a in state["attempts"]] == [
        (attempt["inv"], "REJECTED")
    ]
    assert not rig.s0.activations and not rig.s1.executions
    assert [
        call.headers["idempotency-key"]
        for call in rig.s1.calls
        if call.op == "createExecution"
    ] == [key]
    assert [row["key"] for row in rig.store.rows("SELECT key FROM outbox")] == [key]
