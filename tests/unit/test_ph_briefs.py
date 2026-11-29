from policy_harness.canonical import brief_content_digest


def test_briefs_refresh_handle_and_end(rig):
    r = rig
    while not r.provider.activations:
        assert r.driver.step()
    initial = r.monitor.messages[0]
    r.clock.advance(r.executor.briefs.period_ns)
    assert r.driver.step()
    refresh = r.monitor.messages[-1]
    assert refresh["phase"]["execution_id"] and refresh["sent_at"] != initial["sent_at"]
    assert (
        initial["content_digest"]
        == refresh["content_digest"]
        == brief_content_digest(refresh)
    )
    r.driver.run_until_idle()
    assert r.monitor.messages[-1]["operation"] == "END"
