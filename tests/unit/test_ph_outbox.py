from policy_harness.audit import trace


def test_outbox_fences_between_brief_and_send(rig):
    task = rig.start()
    rig.monitor.on_push = lambda: rig.api.cancel_task("operator", task, "stop")
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    records = trace(rig.store, task)
    denied = next(r["seq"] for r in records if r["kind"] == "dispatch_denied")
    revoked = next(
        r["seq"]
        for r in records
        if r["kind"] == "brief_delivery" and r["data"].get("operation") == "REVOKE"
    )
    assert denied < revoked
    assert (
        rig.store.one(
            "SELECT count(*) FROM attempts JOIN outbox USING(inv) JOIN briefs USING(inv)"
        )[0]
        == 1
    )
