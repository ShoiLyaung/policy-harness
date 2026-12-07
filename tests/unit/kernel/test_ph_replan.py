import json
from dataclasses import replace

import pytest
from policy_harness.kernel import Replan
from policy_harness.plan import FixedPlanner, Halt, PlanGraph, PlanNode
from policy_harness.runtime import Settings

from ..fakes.faults import lost


@pytest.fixture
def rig_config():
    return Settings(max_replans=1, unknown_reverifies=2, feedback_window=1)


def status(rig):
    return rig.api.query_task("operator", rig.task)


def test_parallel_failure_stops_sibling_and_replans_with_feedback(rig):
    # Two simultaneous read-only camera observations on the static profile.
    locate = PlanNode(
        "locate",
        "sim.locate_candidates",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/located@1",
    )
    sibling = replace(locate, id="watch")
    first = PlanGraph((locate, sibling), sibling.id)
    snapshots = []

    class Planner(FixedPlanner):
        def request(self, snapshot):
            snapshots.append(snapshot)
            return super().request(snapshot)

    rig.planner = Planner({1: first, 2: rig.planner.graphs[1]})
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: len(rig.s0.activations) == 2)
    a, b = rig.store.rows("SELECT * FROM attempts ORDER BY rowid")
    assert rig.s1.executions[b["eid"]]["state"] == "RUNNING"
    rig.world.held = "cup.blue"
    rig.s1.finish(a["eid"])
    rig.until(lambda: status(rig)["goal_revision"] == 2)
    assert status(rig)["state"] == "PLANNING"
    assert tuple(rig.store.one("SELECT eid,state FROM cancel_intents")) == (
        b["eid"],
        "READY",
    )
    assert rig.store.one("SELECT frozen FROM outbox WHERE inv=?", (b["inv"],))[0]
    assert rig.driver.step() and [
        v["execution_id"] for v in rig.s1.cancel_keys.values()
    ] == [b["eid"]]
    rig.world.held = None
    rig.s1.auto_finish = True
    rig.until(lambda: status(rig)["state"] == "SUCCESS")
    one, two = snapshots
    assert (one.revision, two.revision, two.replans, two.replan_budget) == (1, 2, 1, 0)
    (feedback,) = two.feedback
    assert (feedback["revision"], feedback["node"], feedback["verdict"]) == (
        1,
        "locate",
        "FAILED",
    )
    (raw,) = rig.store.one(
        "SELECT payload FROM verifications WHERE id=?", (feedback["verification_id"],)
    )
    assert feedback["checks"] == json.loads(raw)["checks"]
    assert feedback["checks"]["intent_satisfied"] == "FALSE"
    assert two.last_cause == {"kind": "node_failed", "node": "locate"}
    assert any(
        c["schema_digest"] == rig.cards["tvla.acquire_object"]["schema_digest"]
        and c["effects"]
        and c["revision"]
        for c in two.capabilities
    )


def test_replan_budget_exhaustion(rig, monkeypatch):
    rig.planner.graphs[2] = rig.planner.graphs[1]
    monkeypatch.setattr(rig.s0, "activate", lambda inv, eid: False)
    rig.start()
    rig.until(lambda: status(rig)["state"] == "FAILED")
    assert (status(rig)["goal_revision"], status(rig)["reason"]) == (
        2,
        "replan_budget_exhausted",
    )
    assert [
        tuple(r)
        for r in rig.store.rows("SELECT from_rev,to_rev FROM replans ORDER BY from_rev")
    ] == [(1, 2), (2, 2)]
    assert all(r[0] == "FAILED" for r in rig.store.rows("SELECT state FROM nodes"))


def test_planner_halt_records_reason(rig):
    rig.planner = FixedPlanner({1: Halt("no feasible plan")})
    rig.start()
    rig.driver.run_until_idle()
    assert (status(rig)["state"], status(rig)["reason"]) == ("FAILED", "planner_halted")
    events, _ = rig.api.stream_task_events("operator", rig.task)
    assert events[-1]["kind"] == "planner_halted"
    assert events[-1]["payload"]["reason"] == "no feasible plan"
    assert not rig.store.rows("SELECT 1 FROM attempts")


def test_unknown_reverification_budget_survives_restart(rig):
    rig.world.occluded = True
    rig.start()
    rig.until(
        lambda: rig.store.one("SELECT reverifies FROM attempts WHERE reverifies=1")
    )
    rig.restart()
    rig.driver.run_until_idle()
    assert len(status(rig)["effects"]) == 1
    rig.until(lambda: status(rig)["goal_revision"] == 2)
    reports = [
        json.loads(r[0])
        for r in rig.store.rows("SELECT payload FROM verifications ORDER BY rowid")
    ]
    assert [r["verdict"] for r in reports] == ["UNKNOWN"] * 3
    assert [r["supersedes"] for r in reports[1:]] == [
        r["verification_id"] for r in reports[:-1]
    ]
    assert rig.store.one("SELECT state FROM nodes WHERE rev=1")[0] == "UNKNOWN"
    assert (
        json.loads(rig.store.one("SELECT cause FROM replans")[0])["kind"]
        == "unknown_exhausted"
    )


def test_cancel_running_execution_retries_same_request_and_settles(rig):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    rig.api.cancel_task("operator", rig.task, "stop")
    intent = rig.store.one("SELECT * FROM cancel_intents")
    assert intent["requested_at"] == rig.clock.now().t
    assert intent["key"] != rig.store.one("SELECT key FROM outbox")[0]
    rig.s1.faults["cancelExecution"].append(("before", lost()))
    assert rig.driver.step()
    rig.restart()
    rig.until(lambda: status(rig)["state"] == "CANCEL_SETTLED")
    sends = [r for r in rig.s1.calls if r.op == "cancelExecution"]
    assert [(r.headers["idempotency-key"], r.body) for r in sends] == [
        (intent["key"], intent["payload"])
    ] * 2
    assert (
        json.loads(rig.store.one("SELECT receipt FROM cancel_intents")[0])["cancel"][
            "state"
        ]
        == "ACCEPTED"
    )


def test_late_success_is_audited_without_advancing_new_revision(rig):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    (eid,) = rig.s1.executions
    rig.s1.finish(eid)
    replan = rig.harness.services.bindings.require(Replan)
    with rig.store.transaction() as tx:
        assert replan(tx, rig.task, 1, {"kind": "correction"}, rig.intent)
        assert not replan(tx, rig.task, 1, {"kind": "node_failed"})
    # The previous execution finished before S1 received the stop request.
    assert rig.lanes.run("core.send_cancel") and rig.lanes.run("core.verify")
    events, _ = rig.api.stream_task_events("operator", rig.task)
    assert any(
        e["kind"] == "execution_read" and e["payload"]["state"] == "SUCCEEDED"
        for e in events
    )
    assert any(
        e["kind"] == "verification" and e["payload"]["goal_revision"] == 1
        for e in events
    )
    assert (
        status(rig)["goal_revision"],
        status(rig)["state"],
        status(rig)["effects"],
    ) == (2, "PLANNING", [])
    snap = rig.driver.build_snapshot(rig.task, 2, rig.intent)
    assert (snap.replans, snap.replan_budget) == (0, 1)


def test_snapshot_and_progress_policies_can_replace_defaults(rig, tmp_path):
    from policy_harness.harness import Harness
    from policy_harness.kernel import ProgressPolicy
    from policy_harness.plan import Snapshot, SnapshotBuilder
    from policy_harness.runtime import Slots

    received = []
    bindings = Slots()

    def snapshot(task, rev, intent):
        received.append((task, rev))
        return Snapshot(task, rev, intent)

    def progress(tx, attempt, verdict):
        received.append((attempt["inv"], verdict))
        tx.db.execute(
            "UPDATE attempts SET state='CLOSED' WHERE inv=?", (attempt["inv"],)
        )
        tx.db.execute(
            "UPDATE tasks SET state='RESYNC' WHERE task=?", (attempt["task"],)
        )

    bindings.provide(SnapshotBuilder, snapshot)
    bindings.provide(ProgressPolicy, progress)
    rig.world.occluded = True
    other = Harness.open(
        tmp_path / "override.sqlite",
        rig.harness.services.ports,
        config=rig.settings,
        modules=(),
        bindings=bindings,
    )
    try:
        task = other.api.submit_task(
            "operator", "custom", rig.intent, body=rig.s0.body_ref["body_id"]
        ).task_id
        other.driver.run_until_idle()
        rig.clock.advance(rig.settings.poll_ns)
        other.driver.run_until_idle()
        assert other.api.query_task("operator", task)["state"] == "RESYNC"
        assert received == [(task, 1), (rig.s0.activations[0], "UNKNOWN")]
        assert not other.store.rows("SELECT 1 FROM replans")
    finally:
        other.close()
