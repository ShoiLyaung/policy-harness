import pytest


def test_verifier_occlusion_supersedes(rig):
    r = rig
    r.world.occluded = True
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "UNKNOWN"
    first = r.api.stream_task_events("user", r.task)[-1]["data"]
    assert first["checks"]["effect_holds"] == "UNKNOWN"
    r.world.occluded = False
    r.driver.reobserve(r.task)
    r.driver.run_until_idle()
    subsequent = [
        e["data"]
        for e in r.api.stream_task_events("user", r.task)
        if e["kind"] == "verification"
    ]
    assert subsequent[1]["supersedes"] == first["verification_id"]
    assert r.provider.activations == 1


def test_applicability_precedes_truth(rig, monkeypatch):
    from dataclasses import replace

    r = rig
    task = r.store.task(r.task)
    obs = r.world.observe(task, "sim/find@1")
    v = r.executor.verifier
    report = v.evaluate(
        task,
        obs.predicate,
        replace(obs, truth="FALSE", revision=0),
        {"execution_id": "e"},
        False,
        {},
        "v",
    )
    assert (
        report["verdict"] == "UNKNOWN" and report["checks"]["effect_holds"] == "UNKNOWN"
    )
    node = replace(r.planner.plans["primary"].nodes[0], when=obs.predicate)
    monkeypatch.setattr(r.world, "observe", lambda *_: replace(obs, target="other"))
    assert r.executor.branch_guard(task, node) == "UNKNOWN"


def test_accepted_cancel_and_stale_verification(rig):
    r = rig
    r.driver.run_until_idle()
    row = r.store.db.execute("SELECT * FROM attempts").fetchone()
    import json

    doc = json.loads(row["latest"])
    doc["cancel"]["state"] = "ACCEPTED"
    assert r.executor.verifier.terminated(doc, True) == "UNKNOWN"
    with r.store.transaction():
        r.store.db.execute("UPDATE tasks SET revision=2")
    r.executor.verify(row)
    assert r.api.stream_task_events("user", r.task)[-1]["kind"] == "stale_verification"


@pytest.mark.parametrize("unrelated", ["predicate", "source", "ref"])
def test_unrelated_counterevidence_is_unknown(rig, monkeypatch, unrelated):
    from dataclasses import replace

    r = rig
    observe = r.world.observe

    def unrelated_false(task, predicate):
        return replace(
            observe(task, predicate),
            truth="FALSE",
            **{unrelated: "other" if unrelated == "predicate" else ""},
        )

    monkeypatch.setattr(r.world, "observe", unrelated_false)
    r.driver.run_until_idle()
    task = r.api.query_task("user", r.task)
    assert task["state"] == "UNKNOWN"
    doc = task["verifications"][-1]
    assert (
        doc["checks"]["effect_holds"] == doc["checks"]["intent_satisfied"] == "UNKNOWN"
    )
    assert doc["predicates"][0]["evidence_refs"] == []
