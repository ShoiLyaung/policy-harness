import pytest
from policy_harness.authorization import DeploymentAuthorization
from policy_harness.model import Blocked


def test_registry_resolver_rechecks_authorization(rig):
    r = rig
    r.executor.resolver.authorization = DeploymentAuthorization(frozenset())
    r.driver.run_until_idle()
    assert r.store.task(r.task)["gap"]["status"] == "UNAUTHORIZED"
    assert r.trace == []


def test_registry_pins_and_detects_tampering(rig):
    registry = rig.registry
    card = registry.get("sim.locate_candidates")
    card["description"] = "changed"
    with pytest.raises(ValueError, match="digest"):
        registry.register(card)
    assert registry.pinned(card["schema_digest"])["description"] != "changed"
    with pytest.raises(Blocked):
        registry.get("absent")


@pytest.mark.parametrize(
    "issue", ["stale", "unknown_domain", "missing_frame", "missing_units"]
)
def test_registry_resolver_evidence_gate(rig, monkeypatch, issue):
    from copy import deepcopy
    from dataclasses import replace

    from policy_harness.contracts.errors import LocalContractError

    r = rig
    original = r.world.snapshot

    def damaged(task):
        ctx = original(task)
        entities = deepcopy(ctx.entities)
        target = entities["cup.red"]
        if issue == "stale":
            target["observed_at"]["t"] = 0
        elif issue == "unknown_domain":
            target["observed_at"]["clock_domain"] = "unmapped"
        else:
            del target["grounding"]["pose_3d"][
                "frame_id" if issue == "missing_frame" else "units"
            ]
        return replace(ctx, entities=entities)

    monkeypatch.setattr(r.world, "snapshot", damaged)
    if issue.startswith("missing"):
        with pytest.raises(LocalContractError):
            r.driver.run_until_idle()
    else:
        r.driver.run_until_idle()
        assert r.store.task(r.task)["gap"]["status"] == "NEED_EVIDENCE"
    assert r.provider.activations == 0 and not r.monitor.messages


def test_registry_resolver_generic_dispatch(rig):
    from policy_harness.canonical import schema_digest

    r = rig
    card = r.registry.get("sim.locate_candidates")
    original = card["schema_digest"]
    card["extensions"] = {"x-vendor": {"opaque": "anything"}}
    card["schema_digest"] = schema_digest(card)
    assert card["schema_digest"] != original
    r.registry.register(card)
    r.provider.cards[card["schema_digest"]] = card
    r.executor.resolver.authorization = DeploymentAuthorization(
        frozenset({("user", "g1-inspire", "3", card["schema_digest"])})
    )
    camera = r.world.roles["camera"]
    for resource in r.s0.body["resources"]:
        if resource["resource_id"] == camera:
            resource["resource_id"] = "sensor.alternative"
    r.world.roles["camera"] = "sensor.alternative"
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "SUCCESS"
    inv = next(iter(r.provider.payloads.values()))
    assert inv["bindings"] == [
        {"role": "camera", "resource_id": "sensor.alternative", "access": "OBSERVE"}
    ]
    assert inv["capability_ref"]["schema_digest"] == card["schema_digest"]
