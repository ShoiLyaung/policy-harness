"""Interleaved producer delivery, cancellation, evidence collection and checkpoint commits."""

import json

import pytest
from policy_harness.contracts.errors import LocalContractError
from policy_harness.inbox import ConfirmedIntent

from .scenario.correction import correction


def confirm(rig, task):
    rig.inputs.records[task, "operator", 1] = ConfirmedIntent(
        task, "operator", 1, "obs.blue", rig.intent
    )


def segment(rig, task, example):
    rig.monitor.sequence = 2
    msg = rig.monitor.publish(
        task, example("observation.utterance-new-request"), deliver=False
    )
    rig.inbox.ingest("monitor.local", task, msg)


def test_cancel_wins_at_checkpoint_commit(rig, example):
    task = rig.start()
    cp = rig.inbox.open_gap(task, "monitor.local", rig.monitor.boot, 3, 3)
    segment(rig, task, example)
    confirm(rig, task)

    def cancel(point):
        if point == "before_checkpoint_commit":
            rig.api.cancel_task("operator", task, "stop")

    rig.executor.cut = cancel
    rig.inbox.complete_gap(rig.driver.recovery)
    state = rig.api.query_task("operator", task)
    assert (state["state"], state["goal_revision"]) == ("CANCEL_REQUESTED", 1)
    assert (
        rig.store.one("SELECT state FROM resync_checkpoints WHERE id=?", (cp,))[0]
        != "OPEN"
    )
    assert not rig.store.one("SELECT 1 FROM trace WHERE kind='resync_resumed'")


def test_shared_gap_waits_for_each_tasks_confirmation(rig, example):
    first = rig.start()
    other = rig.api.submit_task(
        "operator", "other", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    producer, boot = "monitor.local", rig.monitor.boot
    a = rig.inbox.open_gap(first, producer, boot, 3, 3)
    segment(rig, first, example)
    b = rig.inbox.open_gap(other, producer, boot, 3, 3)
    assert a != b and rig.inbox.open_gap(other, producer, boot, 3, 3) == b
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    confirm(rig, other)
    assert rig.inbox.complete_gap(rig.driver.recovery)
    assert rig.api.query_task("operator", other)["goal_revision"] == 2
    assert rig.api.query_task("operator", first)["state"] == "RESYNC"
    confirm(rig, first)
    assert rig.inbox.complete_gap(rig.driver.recovery)
    assert rig.api.query_task("operator", first)["goal_revision"] == 2


def test_unknown_task_gap_does_not_allocate_or_emit(rig):
    before = rig.store.one("SELECT count(*) FROM id_allocations")[0]
    with pytest.raises(ValueError):
        rig.inbox.open_gap("missing", "monitor.local", rig.monitor.boot, 3, 3)
    assert not rig.store.one("SELECT 1 FROM task_events")
    assert rig.store.one("SELECT count(*) FROM id_allocations")[0] == before


def review_event(rig, example):
    event = example("event.user-correction-interrupt")
    event.pop("protection_ref")
    event["event_id"] = "review.1"
    a = rig.store.one(
        "SELECT a.*,b.id FROM attempts a JOIN briefs b USING(inv) ORDER BY a.rowid LIMIT 1"
    )
    event["scope"].update(task_id=rig.task, execution_ids=[a["eid"]])
    event["kind"] = "world/review"
    event["interrupt"].update(
        disposition="REEVALUATE",
        affected_execution_ids=[a["eid"]],
        reason_code="world/review",
    )
    event["detection"]["phase_contexts"][0].update(
        task_id=rig.task,
        plan_node_id=a["node"],
        invocation_id=a["inv"],
        execution_id=a["eid"],
        brief_id=a["id"],
    )
    return event


@pytest.mark.parametrize("phase", ["EXECUTION", "TASK_REVISION"])
def test_node_fence_wins_during_measurement(rig, example, monkeypatch, phase):
    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE state='VERIFY'"))
    measure = rig.world.measure

    def interrupt(task, rev, predicate, params):
        level = "TASK_REVISION" if "predicate" in params else "EXECUTION"
        if phase == level and not rig.store.one("SELECT 1 FROM node_fences"):
            event = rig.monitor.publish(task, review_event(rig, example), deliver=False)
            rig.inbox.ingest("monitor.local", task, event)
        return measure(task, rev, predicate, params)

    monkeypatch.setattr(rig.world, "measure", interrupt)
    rig.driver.verify()
    assert rig.store.one("SELECT 1 FROM node_fences")
    assert rig.api.query_task("operator", rig.task)["state"] == "ACTIVE"
    records = [
        json.loads(r[0]) for r in rig.store.rows("SELECT payload FROM verifications")
    ]
    assert all(v["verdict"] != "SUCCESS" for v in records)
    assert rig.store.one("SELECT state FROM attempts")[0] == "VERIFY"


def test_superseded_fence_allows_historical_verification(rig, example):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    event = rig.monitor.publish(rig.task, review_event(rig, example), deliver=False)
    rig.inbox.ingest("monitor.local", rig.task, event)
    rig.planner.graphs[2] = rig.planner.graphs[1]
    correction(rig, example)
    rig.until(lambda: rig.api.query_task("operator", rig.task)["goal_revision"] == 2)
    rig.driver.run_until_idle()
    rig.clock.advance(2 * rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts WHERE rev=1")[0] == "CLOSED"
    assert rig.driver.recovery.settled(rig.task, 1)
    assert not any(
        json.loads(v[0])["verdict"] == "SUCCESS"
        for v in rig.store.rows("SELECT payload FROM verifications WHERE rev=1")
    )


def test_zero_based_reordered_first_correction(rig, example):
    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: rig.s0.activations)
    obs, event = correction(rig, example, deliver=False)
    # A previously unseen boot. Its first packet happens to arrive second.
    for msg, n in ((event, 1), (obs, 0)):
        msg["producer"].update(boot_id="zero-boot", sequence=n)
        rig.inbox.ingest("monitor.local", rig.task, msg)
    rig.inbox.drain()
    assert rig.api.query_task("operator", rig.task)["goal_revision"] == 2
    assert [
        r[0]
        for r in rig.store.rows(
            "SELECT processed FROM inbox WHERE boot='zero-boot' ORDER BY seq"
        )
    ] == [1, 1]


def test_handleless_context_cannot_fence_foreign_task(rig, example):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    other = rig.api.submit_task(
        "operator", "foreign", rig.intent, body="different"
    ).task_id
    rig.until(lambda: rig.store.one("SELECT 1 FROM nodes WHERE task=?", (other,)))
    event = review_event(rig, example)
    phase = event["detection"]["phase_contexts"][0]
    del phase["invocation_id"], phase["execution_id"]
    phase["task_id"] = other
    event["interrupt"]["affected_execution_ids"] = []
    packet = rig.monitor.publish(rig.task, event, deliver=False)
    rig.inbox.ingest("monitor.local", rig.task, packet)
    assert not rig.store.one("SELECT 1 FROM node_fences WHERE task=?", (other,))


def test_contextual_baseline_waits_for_matching_s0_event(rig, example):
    rig.start()
    event = example("event.baseline-fall-unknown-intent")
    event["scope"]["task_id"] = rig.task
    receipt = rig.s0.protect(event)
    del event["protection_ref"], event["payload"]["requested_level"]
    rig.contracts.validate("./schemas/event.schema.json", event)
    packet = rig.monitor.publish(rig.task, event, deliver=False)
    rig.inbox.ingest("monitor.local", rig.task, packet)
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")
    rig.inbox.ingest("s0.local", rig.task, receipt)
    assert not rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='L'")


def test_idle_exception_requires_registered_rule(rig, example):
    task = rig.start()
    event = example("event.baseline-fall-idle")
    event["detection"]["rule_ref"] = "baseline/unregistered@1"
    packet = rig.monitor.publish(task, event, deliver=False)
    with pytest.raises(LocalContractError):
        rig.inbox.ingest("monitor.local", task, packet)
    assert not rig.store.one("SELECT 1 FROM inbox")
