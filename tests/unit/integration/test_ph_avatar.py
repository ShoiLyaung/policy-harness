from copy import deepcopy

import pytest
from policy_harness.canonical import schema_digest
from policy_harness.contracts.errors import LocalContractError
from policy_harness.model import GapReport
from policy_harness.ports import BoundCall

from ..fakes.faults import lost


def test_inventory_full_stack_recovers_and_verifies(avatar):
    assert {m.name for m in avatar.store.assembly.modules} == {
        "interrupts",
        "resolver",
        "monitoring",
        "recovery",
        "reconcile",
    }
    avatar.s1.faults["createExecution"].append(("after", lost()))
    avatar.start()
    avatar.until(
        lambda: avatar.api.query_task("operator", avatar.task)["state"] == "SUCCESS"
    )
    assert avatar.world.items == {"coin"}
    assert len(avatar.s0.activations) == 1
    calls = [req.op for req in avatar.s1.calls]
    assert calls.count("createExecution") == 1 and "lookupInvocation" in calls


@pytest.mark.parametrize(
    "fault", ["resource", "sensor", "scope", "uppercase", "unknown_profile"]
)
def test_registration_rejects_undeclared_vocabulary(avatar, fault):
    body = deepcopy(avatar.s0.profile)
    if fault == "unknown_profile":
        body["embodiment_profiles"] = ["session@2"]
    elif fault == "scope":
        body["s0_profiles"][0]["scope_kinds"] = ["other/hands"]
    elif fault == "sensor":
        body["sensors"][0]["information"] = ["other/items"]
    else:
        body["resources"][0]["kind"] = "other/view" if fault == "resource" else "SENSOR"
    with pytest.raises(LocalContractError):
        avatar.registry.register_body(body)
    body = deepcopy(avatar.s0.profile)
    body["resources"][0]["kind"] = "x-private/view"
    avatar.registry.register_body(body)


def test_contact_default_preserves_pinned_card_and_binding(avatar):
    from dataclasses import replace

    node = avatar.planner.graphs[1].nodes[0]
    ctx = avatar.world.context("player", "task", 1, avatar.intent)
    before = avatar.resolver.resolve(node, ctx, avatar.intent)
    assert isinstance(before, BoundCall) and "contact" not in before.card["semantics"]
    card = deepcopy(before.card)
    card["semantics"]["contact"] = {"regime": "NONE", "payload": "NONE"}
    card["schema_digest"] = schema_digest(card)
    avatar.registry.register(card)
    avatar.resolver.authority = replace(
        avatar.auth,
        grants=avatar.auth.grants | {("player", "1", card["schema_digest"])},
    )
    after = avatar.resolver.resolve(node, ctx, avatar.intent)
    assert isinstance(after, BoundCall)
    assert before.invocation["bindings"] == after.invocation["bindings"]
    assert (
        "contact"
        not in avatar.registry.pinned(before.card["schema_digest"])["semantics"]
    )
    ctx.body["sensors"][0]["information"] = ["avatar/other"]
    assert isinstance(avatar.resolver.resolve(node, ctx, avatar.intent), GapReport)


def test_profile_selects_physical_axis_rules(avatar):
    body = deepcopy(avatar.s0.profile)
    body["resources"][0]["axis_roles"] = {"travel": "absent"}
    avatar.registry.register_body(body)
    body["sensors"][0]["available"] = 1  # Equal to True in Python, invalid on the wire.
    with pytest.raises(LocalContractError):
        avatar.registry.register_body(body)
    body["sensors"][0]["available"] = True
    body["embodiment_profiles"].append("physical-body@1")
    with pytest.raises(LocalContractError, match="axis role"):
        avatar.registry.register_body(body)
