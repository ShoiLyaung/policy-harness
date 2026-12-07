import pytest
from policy_harness.contracts.errors import LocalContractError

from ...fakes.modules.interrupts import confirm, segment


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
    assert rig.inbox.complete_gap()
    assert rig.api.query_task("operator", other)["goal_revision"] == 2
    assert rig.api.query_task("operator", first)["state"] == "RESYNC"
    confirm(rig, first)
    assert rig.inbox.complete_gap()
    assert rig.api.query_task("operator", first)["goal_revision"] == 2


def test_unknown_task_gap_does_not_allocate_or_emit(rig):
    before = rig.store.one("SELECT count(*) FROM id_allocations")[0]
    with pytest.raises(ValueError):
        rig.inbox.open_gap("missing", "monitor.local", rig.monitor.boot, 3, 3)
    assert not rig.store.one("SELECT 1 FROM task_events")
    assert rig.store.one("SELECT count(*) FROM id_allocations")[0] == before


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
