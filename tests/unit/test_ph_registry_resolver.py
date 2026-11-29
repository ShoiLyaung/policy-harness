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
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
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


def test_invalid_plan_does_not_stop_other_tasks(rig):
    from dataclasses import replace

    r = rig
    graph = r.planner.plans["primary"]
    r.planner.plans["bad"] = replace(graph, nodes=(replace(graph.nodes[0], params={}),))
    bad = r.api.submit_task("user", "bad", {**r.intent, "plan": "bad"}).task_id
    good = r.api.submit_task("user", "good", r.intent).task_id
    r.driver.run_until_idle()
    assert (
        r.store.task(bad)["state"] == "BLOCKED"
        and r.store.task(good)["state"] == "SUCCESS"
    )


def test_required_resource_kind_and_axisless_sensor(rig):
    from policy_harness.resolver import primary_contact_source

    r = rig
    c = r.registry.get("tvla.acquire_object")
    selector = next(
        p
        for p in c["semantics"]["preconditions"]
        if p["id"] == "generic/contact_evidence_available@2"
    )["args"][1]
    hand = next(x for x in r.s0.body["resources"] if x["resource_id"] == "RH")
    sensor = next(
        x for x in r.s0.body["sensors"] if x["sensor_id"] == "right.hand.force"
    )
    from copy import deepcopy

    axisless = deepcopy(selector)
    axisless.pop("channel_axis_roles")
    with pytest.raises(Blocked):
        primary_contact_source(r.s0.body, hand, axisless)
    del sensor["channels"][0]["axis_id"]
    with pytest.raises(Blocked):
        primary_contact_source(r.s0.body, hand, selector)
    from policy_harness.canonical import schema_digest

    c = r.registry.get("sim.locate_candidates")
    c["body_requirements"]["resource_kinds"].append("TORSO")
    c["schema_digest"] = schema_digest(c)
    r.registry.register(c)
    r.executor.resolver.authorization = DeploymentAuthorization(
        frozenset({("user", "g1-inspire", "3", c["schema_digest"])})
    )
    r.s0.body["resources"] = [x for x in r.s0.body["resources"] if x["kind"] != "TORSO"]
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED" and not r.trace


@pytest.mark.parametrize(
    "access,problem",
    [
        ("DEPEND", "missing"),
        ("TAKEOVER", "missing"),
        ("DEPEND", "consumed"),
        ("TAKEOVER", "dependent"),
    ],
)
def test_handoff_rejects_unusable_token(rig, access, problem):
    from policy_harness.plan import PlanNode

    r = rig
    r.world.held = "cup.red"
    c = r.registry.get(
        "tvla.move_payload" if access == "DEPEND" else "sim.release_to_support"
    )
    node = PlanNode(
        "n",
        c["capability_id"],
        "sim/result@1",
        {"target_id": "cup.red", "destination_id": "shelf"},
    )
    task = r.store.task(r.task)
    r.s0.tokens["RH"] = "live"
    ctx = r.world.snapshot(task)
    tokens = (
        {}
        if problem == "missing"
        else {"RH": "consumed" if problem == "consumed" else "live"}
    )
    if problem == "dependent":
        next(x for x in ctx.evidence["resources"] if x["resource_id"] == "RH")[
            "dependent_execution_ids"
        ] = ["busy"]
    with pytest.raises(Blocked, match="handoff"):
        r.executor.resolver.resolve(task, node, ctx, tokens)
