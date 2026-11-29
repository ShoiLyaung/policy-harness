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


def test_briefs_restart_requires_d8_and_live_execution(rig):
    from .test_ph_crash_matrix import restart

    r = rig
    r.provider.auto_finish = False
    while not r.provider.activations:
        r.driver.step()
    initial = r.monitor.messages[-1]
    restart(r)
    r.executor.briefs.boot = "core.restarted"
    r.clock.advance(r.executor.briefs.period_ns)
    r.provider.inject("lookupInvocation", "before", 503)
    assert r.driver.step()
    assert len(r.monitor.messages) == 1
    r.clock.advance(10_000_000)
    assert r.driver.step() and r.driver.step() and r.driver.step()
    assert r.provider.calls[-2:] == ["lookupInvocation", "getExecution"]
    refresh = r.monitor.messages[-1]
    assert refresh["phase"]["execution_id"]
    assert (
        refresh["brief_id"] == initial["brief_id"]
        and refresh["producer"]["boot_id"] == initial["producer"]["boot_id"]
    )


def test_briefs_restart_finishes_ended_phase(rig):
    import pytest

    from .test_ph_crash_matrix import SimulatedCrash, restart

    r = rig

    def cut(p):
        if p == "after_terminal_commit":
            raise SimulatedCrash

    r.executor.crash = cut
    with pytest.raises(SimulatedCrash):
        r.driver.run_until_idle()
    restart(r)
    r.driver.run_until_idle()
    assert [m.get("operation") for m in r.monitor.messages] == [None, "END"]
