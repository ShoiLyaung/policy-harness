from policy_harness.audit import trace


def test_outbox_fences_between_brief_and_send(rig):
    task = rig.start()
    rig.monitor.on_push = lambda: rig.api.cancel_task("operator", task, "stop")
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    assert [r["kind"] for r in trace(rig.store, task)][-1] == "dispatch_denied"
    assert (
        rig.store.one(
            "SELECT count(*) FROM attempts JOIN outbox USING(inv) JOIN briefs USING(inv)"
        )[0]
        == 1
    )
