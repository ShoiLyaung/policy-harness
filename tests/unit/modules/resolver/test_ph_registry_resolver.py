from copy import deepcopy

import pytest
from policy_harness.canonical import schema_digest
from policy_harness.contracts.errors import LocalContractError


def test_registry_pin_and_closure(rig):
    c = deepcopy(next(iter(rig.cards.values())))
    old = c["schema_digest"]
    c["description"] = "updated"
    with pytest.raises(LocalContractError):
        rig.registry.register(c)
    c["schema_digest"] = schema_digest(c)
    rig.registry.register(c)
    assert rig.registry.pinned(old)["description"] != c["description"]
    c["parameter_schema"] = {"$ref": "https://invalid.example/schema"}
    c["schema_digest"] = schema_digest(c)
    with pytest.raises(LocalContractError):
        rig.registry.register(c)


def test_registry_resolver_content_addressed_closure(rig):
    from policy_harness.canonical import sha256_digest
    from policy_harness.modules.resolver.registry import Registry

    bundle = {
        "$defs": {"coordinate": {"type": "object", "required": ["frame_id", "units"]}}
    }
    urn = "urn:" + sha256_digest(bundle)
    registry = Registry(rig.contracts, {urn: bundle})
    card = deepcopy(rig.cards["tvla.acquire_object"])
    card["parameter_schema"] = {
        "type": "object",
        "properties": {"pose": {"$ref": urn + "#/$defs/coordinate"}},
        "required": ["pose"],
    }
    card["schema_digest"] = schema_digest(card)
    registry.register(card)
    registry.validate_payload(
        card["parameter_schema"], {"pose": {"frame_id": "body", "units": "m"}}
    )
    with pytest.raises(LocalContractError):
        registry.validate_payload(card["parameter_schema"], {"pose": {}})
    with pytest.raises(LocalContractError):
        Registry(rig.contracts, {urn: {"$defs": {}}})


def test_snapshot_uses_current_registry_revision(rig):
    rig.start()
    name = "sim.locate_candidates"
    card = {
        **rig.cards[name],
        "capability_revision": "next",
        "description": "updated observation",
    }
    card["schema_digest"] = schema_digest(card)
    rig.cards[name] = card
    assert rig.registry.refresh(rig.client)
    snapshot = rig.driver.build_snapshot(rig.task, 1, rig.intent)
    (candidate,) = [c for c in snapshot.capabilities if c["capability_id"] == name]
    assert (
        candidate["revision"],
        candidate["schema_digest"],
        candidate["description"],
    ) == (
        "next",
        card["schema_digest"],
        "updated observation",
    )
