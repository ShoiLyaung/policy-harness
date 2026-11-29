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
