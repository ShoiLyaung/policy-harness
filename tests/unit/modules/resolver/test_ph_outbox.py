from policy_harness.audit import trace


def test_outbox_stale_frozen_grounding(rig):
    task = rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts"))
    rig.clock.advance(251_000_000)
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    assert any(r["kind"] == "dispatch_denied" for r in trace(rig.store, task))
