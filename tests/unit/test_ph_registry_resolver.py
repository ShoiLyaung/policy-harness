from copy import deepcopy

import pytest
from policy_harness.canonical import schema_digest
from policy_harness.contracts.errors import LocalContractError
from policy_harness.model import GapReport
from policy_harness.resolver import BoundCall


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


def test_registry_resolver_conflicting_grant(rig):
    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: rig.s0.activations)
    node = rig.planner.graphs[1].nodes[0]
    bound = rig.resolver.resolve(
        node, rig.world.context("", rig.task, 1, rig.intent), rig.intent
    )
    assert isinstance(bound, GapReport) and bound.reason == "resolver/resource_busy"
    assert len(rig.s0.activations) == 1


def test_registry_resolver_requires_proven_token(rig):
    from policy_harness.plan import PlanNode

    rig.start()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    task = rig.store.one("SELECT * FROM tasks")
    n = PlanNode(
        "carry",
        "tvla.move_payload",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/carried@1",
    )
    assert isinstance(rig.executor.resolve(task, n), BoundCall)
    rig.s0.tokens["RH"] = "forged"
    assert isinstance(rig.executor.resolve(task, n), GapReport)
    rig.s0.tokens.clear()
    assert isinstance(rig.executor.resolve(task, n), GapReport)


def test_registry_resolver_provider_metadata_and_resource_names(rig):
    from policy_harness.authorization import DeploymentAuthorization
    from policy_harness.resolver import Resolver

    node = rig.planner.graphs[1].nodes[0]
    card = deepcopy(rig.cards[node.capability])
    card["extensions"] = {"x-test-label": {"label": "opaque"}}
    card["schema_digest"] = schema_digest(card)
    rig.registry.register(card)
    auth = DeploymentAuthorization(
        rig.auth.grants
        | {
            (
                rig.s0.body_ref["body_id"],
                rig.s0.body_ref["profile_revision"],
                card["schema_digest"],
            )
        },
        rig.auth.clause_kinds,
        rig.auth.policies,
    )
    rig.s0.profile = deepcopy(rig.s0.profile)
    for resource in rig.s0.profile["resources"]:
        resource["resource_id"] = "alias." + resource["resource_id"]
        if "parent_resource_id" in resource:
            resource["parent_resource_id"] = "alias." + resource["parent_resource_id"]
    for sensor in rig.s0.profile["sensors"]:
        sensor["resource_id"] = "alias." + sensor["resource_id"]
    rig.world.roles = {name: "alias." + rid for name, rid in rig.world.roles.items()}
    resolver = Resolver(rig.registry, auth, rig.clock)
    bound = resolver.resolve(node, rig.world.context("", "", 1, rig.intent), rig.intent)
    assert isinstance(bound, BoundCall)
    assert bound.invocation["capability_ref"]["schema_digest"] == card["schema_digest"]
    assert all(
        b["resource_id"].startswith("alias.") for b in bound.invocation["bindings"]
    )

    rig.resolver.authority = auth
    rig.cards[node.capability] = card
    task = rig.start()
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    assert len(rig.s0.activations) == 1
    assert (
        rig.s1.inputs[rig.s0.activations[0]]["bindings"] == bound.invocation["bindings"]
    )


def test_registry_resolver_content_addressed_closure(rig):
    from policy_harness.canonical import sha256_digest
    from policy_harness.registry import Registry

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


def test_registry_resolver_waits_for_busy_resource(rig):
    rig.s0.claims["RA"] = [
        {"execution_id": "other", "access": "DRIVE", "generation": 8}
    ]
    rig.start()
    rig.driver.run_until_idle()
    assert (
        not rig.s0.activations
        and rig.store.one("SELECT state FROM nodes")[0] == "BLOCKED"
    )
    rig.s0.claims["RA"].clear()
    rig.until(lambda: rig.s0.activations)
    assert len(rig.s0.activations) == 1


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
            target["observed_at"]["t"] = 0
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


def test_invalid_plan_does_not_stop_other_tasks(rig):
    from dataclasses import replace

    from policy_harness.plan import PlanGraph

    pick = rig.planner.graphs[1].nodes[0]
    bad = rig.start()
    rig.planner.graphs[1] = PlanGraph((replace(pick, params={}),), pick.id)
    assert rig.driver.plan() and rig.driver.plan()
    rig.planner.graphs[1] = PlanGraph((pick,), pick.id)
    good = rig.api.submit_task(
        "operator", "good", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.until(lambda: rig.api.query_task("operator", good)["state"] == "SUCCESS")
    assert rig.api.query_task("operator", bad)["nodes"][0]["state"] == "BLOCKED"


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


@pytest.mark.parametrize(
    "access,problem",
    [("DEPEND", "missing"), ("TAKEOVER", "missing"), ("TAKEOVER", "dependent")],
)
def test_handoff_rejects_unusable_token(rig, access, problem):
    from policy_harness.plan import PlanNode

    rig.start()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    if problem == "missing":
        # The controller has a live token, but Core has no recorded handoff.
        with rig.store.transaction() as tx:
            tx.db.execute("DELETE FROM handoffs WHERE rid='RH'")
    else:
        rig.s0.claims["RH"] = [
            {"execution_id": "reader", "access": "DEPEND", "generation": 10}
        ]
    cap = "tvla.move_payload" if access == "DEPEND" else "sim.release_to_support"
    node = PlanNode(
        "use", cap, {"target_id": "cup.red", "destination_id": "shelf"}, "sim/carried@1"
    )
    task = rig.store.one("SELECT * FROM tasks")
    assert isinstance(rig.executor.resolve(task, node), GapReport)
