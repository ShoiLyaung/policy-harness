from copy import deepcopy

import pytest
from policy_harness.canonical import schema_digest
from policy_harness.model import GapReport
from policy_harness.ports import BoundCall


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
    assert isinstance(rig.dispatch.resolve(task, n), BoundCall)
    rig.s0.tokens["RH"] = "forged"
    assert isinstance(rig.dispatch.resolve(task, n), GapReport)
    rig.s0.tokens.clear()
    assert isinstance(rig.dispatch.resolve(task, n), GapReport)


def test_registry_resolver_provider_metadata_and_resource_names(rig):
    from policy_harness.modules.resolver.authorization import DeploymentAuthorization
    from policy_harness.modules.resolver.binding import Resolver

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
        for channel in sensor.get("channels", []):
            if "measured_resource_id" in channel:
                channel["measured_resource_id"] = "alias." + channel["measured_resource_id"]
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


def test_invalid_plan_does_not_stop_other_tasks(rig):
    from dataclasses import replace

    from policy_harness.plan import PlanGraph

    pick = rig.planner.graphs[1].nodes[0]
    bad = rig.start()
    rig.planner.graphs[1] = PlanGraph((replace(pick, params={}),), pick.id)
    assert rig.lanes.run("core.plan") and rig.lanes.run("core.plan")
    rig.planner.graphs[1] = PlanGraph((pick,), pick.id)
    good = rig.api.submit_task(
        "operator", "good", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.until(lambda: rig.api.query_task("operator", good)["state"] == "SUCCESS")
    assert rig.api.query_task("operator", bad)["nodes"][0]["state"] == "BLOCKED"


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
    assert isinstance(rig.dispatch.resolve(task, node), GapReport)
