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
