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
