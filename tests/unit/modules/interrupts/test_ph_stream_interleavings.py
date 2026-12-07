import pytest
from policy_harness.contracts.errors import LocalContractError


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
