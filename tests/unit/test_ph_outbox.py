import json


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
