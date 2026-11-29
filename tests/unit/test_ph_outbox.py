import json

import pytest


def test_outbox_freeze_before_send(rig):
    r = rig
    while not (row := r.store.db.execute("SELECT * FROM attempts").fetchone()):
        assert r.driver.step()
    assert r.trace == []
    assert (
        json.loads(row["brief"])["phase"]["invocation_id"]
        == json.loads(row["invocation"])["invocation_id"]
    )
    r.clock.advance(1_000_000_000)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
    assert r.provider.activations == 0


def test_outbox_conflicting_scope_stays_fenced(rig_factory):
    from policy_harness.plan import PlanGraph, PlanNode

    r = rig_factory(
        lambda _: {
            "primary": PlanGraph(
                (
                    PlanNode(
                        "move",
                        "sim.move_unloaded",
                        "sim/approach@1",
                        {"target_id": "cup.red", "destination_id": "shelf"},
                    ),
                ),
                "move",
                "sim/approach@1",
            )
        }
    )
    r.provider.inject("createExecution", "before", 500)
    r.driver.run_until_idle()
    other = r.api.submit_task("user", "other", r.intent).task_id
    r.driver.run_until_idle()
    assert r.store.task(other)["state"] == "BLOCKED"
    assert (
        r.provider.activations == 0 and r.provider.calls.count("createExecution") == 1
    )


@pytest.mark.parametrize(
    ("second_arm", "revision", "compatible", "expected"),
    [
        ("LA", "3", False, "BLOCKED"),
        ("LA", "3", True, "SUCCESS"),
        pytest.param("LA", "3", "wrong_observer", "BLOCKED", id="wrong-observer"),
        ("RA", "4", True, "BLOCKED"),
    ],
)
def test_concurrent_body_compatibility(
    rig_factory, second_arm, revision, compatible, expected
):
    from policy_harness.authorization import DeploymentAuthorization
    from policy_harness.plan import PlanGraph, PlanNode

    r = rig_factory(
        lambda _: {
            "primary": PlanGraph(
                (
                    PlanNode(
                        "move",
                        "sim.move_unloaded",
                        "sim/approach@1",
                        {"target_id": "cup.red", "destination_id": "shelf"},
                    ),
                ),
                "move",
                "sim/approach@1",
            )
        }
    )
    r.provider.inject("createExecution", "before", 500)
    r.driver.run_until_idle()
    r.world.roles["arm"] = second_arm
    r.s0.body["profile_revision"] = revision
    c = r.registry.get("sim.move_unloaded")
    r.executor.resolver.authorization = DeploymentAuthorization(
        frozenset({("user", "g1-inspire", revision, c["schema_digest"])})
    )
    r.s0.body["compatible_combinations"] = (
        [
            {
                "combination_id": "pair",
                "conditions": [],
                "bindings": [
                    {"resource_id": rid, "access": kind, "role": rid}
                    for rid, kind in (
                        ("RA", "DRIVE"),
                        ("LA", "DRIVE"),
                        ("L", "MAINTAINED"),
                        ("RH" if compatible == "wrong_observer" else "E", "OBSERVE"),
                    )
                ],
            }
        ]
        if compatible
        else []
    )
    second = r.api.submit_task("user", "second", r.intent).task_id
    r.driver.run_until_idle()
    assert r.store.task(second)["state"] == expected
    assert r.provider.activations == int(expected == "SUCCESS")
