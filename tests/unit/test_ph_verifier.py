import pytest
from policy_harness.audit import trace


def test_verifier_reobserves_unknown(rig):
    task = rig.start()
    rig.until(lambda: bool(rig.s0.activations))
    rig.world.occluded = True
    rig.until(lambda: any(r["kind"] == "verification" for r in trace(rig.store, task)))
    first = next(
        r["data"] for r in trace(rig.store, task) if r["kind"] == "verification"
    )
    assert first["checks"] == {
        "accepted": "TRUE",
        "terminated": "TRUE",
        "effect_holds": "UNKNOWN",
        "intent_satisfied": "UNKNOWN",
    }
    rig.world.occluded = False
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    assert any(
        r["data"].get("supersedes") == first["verification_id"]
        for r in trace(rig.store, task)
    )


def test_verifier_wrong_object(rig):
    task = rig.start()

    def wrong(inv):
        rig.world.held = "cup.blue"

    rig.world.effect = wrong
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "FAILED")
    assert any(
        r["kind"] == "verification" and r["data"]["checks"]["effect_holds"] == "FALSE"
        for r in trace(rig.store, task)
    )


def test_accepted_cancel_and_stale_verification(rig):
    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE state='VERIFY'"))
    a = rig.store.one("SELECT * FROM attempts")
    execution = rig.store.execution(a)
    execution["cancel"]["state"] = "ACCEPTED"
    assert rig.driver.verifier.terminated(execution, True) == "UNKNOWN"
    with rig.store.transaction() as tx:
        tx.db.execute("UPDATE tasks SET rev=2 WHERE task=?", (rig.task,))
    assert rig.driver.verify()
    reports = [
        e["data"] for e in trace(rig.store, rig.task) if e["kind"] == "verification"
    ]
    assert reports and all(
        v["goal_revision"] == 1 and v["verdict"] != "SUCCESS" for v in reports
    )


@pytest.mark.parametrize("unrelated", ["predicate", "source", "ref"])
def test_unrelated_counterevidence_is_unknown(rig, monkeypatch, unrelated):
    from dataclasses import replace

    fact = rig.world.fact("FALSE")

    def bad_sample(task, revision, predicate, params):
        if unrelated == "predicate":
            # World qualifies its sample against the requested predicate on main.
            return replace(fact, valid=predicate == "sim/other@1")
        return replace(fact, **{"id" if unrelated == "ref" else "source": ""})

    monkeypatch.setattr(rig.world, "measure", bad_sample)
    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM verifications"))
    report = rig.api.query_task("operator", rig.task)["effects"][-1]
    assert report["verdict"] == "UNKNOWN"
    assert (
        report["checks"]["effect_holds"]
        == report["checks"]["intent_satisfied"]
        == "UNKNOWN"
    )
    assert report["predicates"][0]["evidence_refs"] == []


def test_applicability_precedes_truth(rig, monkeypatch):
    from dataclasses import replace

    from policy_harness.plan import FixedPlanner, PlanGraph

    # The World port on main qualifies a sample for the requested revision and target.
    def cached(task, revision, predicate, params):
        if predicate == "core/path_clear@1":
            return replace(
                rig.world.fact("TRUE"), valid=params.get("target_id") == "cup.blue"
            )
        return replace(rig.world.fact("FALSE"), valid=revision == 0)

    node = replace(rig.planner.graphs[1].nodes[0], condition="core/path_clear@1")
    rig.planner = FixedPlanner({1: PlanGraph((node,), node.id)})
    monkeypatch.setattr(rig.world, "measure", cached)
    rig.start()
    rig.driver.run_until_idle()
    assert (
        rig.store.one("SELECT state FROM nodes")[0] == "READY"
        and not rig.monitor.messages
    )
    v = rig.driver.verifier
    old = cached(rig.task, 1, node.effect, node.params)
    assert (
        v.effect_holds(old) == "UNKNOWN" and v.intent_satisfied(True, old) == "UNKNOWN"
    )
