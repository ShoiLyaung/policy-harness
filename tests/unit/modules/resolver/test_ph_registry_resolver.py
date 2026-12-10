from copy import deepcopy

import pytest
from policy_harness.canonical import schema_digest
from policy_harness.contracts.errors import LocalContractError
from policy_harness.model import GapReport
from policy_harness.ports import BoundCall


@pytest.fixture
def original_pick():
    return True


def test_registry_resolver_bindings(rig):
    n = rig.planner.graphs[1].nodes[0]
    ctx = rig.world.context("", "", 1, rig.intent)
    assert isinstance(rig.resolver.resolve(n, ctx, rig.intent), BoundCall)
    ctx.roles["hand"] = "LH"
    assert isinstance(rig.resolver.resolve(n, ctx, rig.intent), GapReport)
    ctx.roles["hand"] = "RH"
    del ctx.entities["cup.red"]["grounding"]["bbox"]["frame_id"]
    assert isinstance(rig.resolver.resolve(n, ctx, rig.intent), GapReport)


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


@pytest.mark.parametrize(
    "issue", ["stale", "unknown_domain", "missing_frame", "missing_units"]
)
def test_registry_resolver_evidence_gate(rig, monkeypatch, issue):
    context = rig.world.context
    rig.clock.advance(300_000_000)

    def damaged(*args):
        ctx = context(*args)
        target = ctx.entities["cup.red"]
        if issue == "stale":
            target["observed_at"]["t"] = "0"
        elif issue == "unknown_domain":
            target["observed_at"]["clock_domain"] = "unmapped"
        else:
            del target["grounding"]["bbox"][
                "frame_id" if issue == "missing_frame" else "units"
            ]
        return ctx

    monkeypatch.setattr(rig.world, "context", damaged)
    rig.start()
    rig.driver.run_until_idle()
    node = rig.api.query_task("operator", rig.task)["nodes"][0]
    assert node["state"] == "BLOCKED" and node["gap"]["status"] == "CONDITIONAL"
    assert not rig.s0.activations and not rig.monitor.messages


@pytest.mark.parametrize("missing", ["resource_kind", "sensor_axis", "selector_axes"])
def test_required_resource_kind_and_axisless_sensor(rig, missing):
    from dataclasses import replace

    node = rig.planner.graphs[1].nodes[0]
    card = deepcopy(rig.cards[node.capability])
    if missing == "resource_kind":
        card["body_requirements"]["resource_kinds"].append("TORSO")
        rig.s0.profile["resources"] = [
            r for r in rig.s0.profile["resources"] if r["kind"] != "TORSO"
        ]
    elif missing == "selector_axes":
        pred = next(
            p
            for p in card["semantics"]["preconditions"]
            if p["id"] == "generic/contact_evidence_available@2"
        )
        del pred["args"][1]["channel_axis_roles"]
    else:
        sensor = next(
            s for s in rig.s0.profile["sensors"] if s["sensor_id"] == "right.hand.force"
        )
        del sensor["channels"][0]["axis_id"]
    card["schema_digest"] = schema_digest(card)
    rig.registry.register(card)
    body = rig.s0.body_ref
    rig.resolver.authority = replace(
        rig.auth,
        grants=rig.auth.grants
        | {(body["body_id"], body["profile_revision"], card["schema_digest"])},
    )
    rig.start()
    rig.driver.run_until_idle()
    assert rig.api.query_task("operator", rig.task)["nodes"][0]["state"] == "BLOCKED"
    assert not rig.s0.activations and not rig.monitor.messages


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
