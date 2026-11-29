from policy_harness.canonical import brief_content_digest


def test_briefs_periodic_identity(rig):
    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: len(rig.monitor.messages) >= 3)
    first, *refreshes = rig.monitor.messages
    assert all(
        r["brief_id"] == first["brief_id"]
        and brief_content_digest(r) == first["content_digest"]
        for r in refreshes
    )
    assert all(r["phase"]["execution_id"] for r in refreshes)
    assert refreshes[-1]["sent_at"]["t"] > first["sent_at"]["t"]


def test_briefs_restart_reconciles_first(rig):
    from policy_harness.audit import trace
    from policy_harness.s1.port import RawReply

    task = rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: len(rig.monitor.messages) >= 2)
    first = rig.monitor.messages[0]
    offset = len(rig.monitor.messages)
    last = trace(rig.store, task)[-1]["seq"]
    rig.clock.advance(20_000_000)
    rig.s1.faults["lookupInvocation"].append(
        ("before", RawReply(404, "application/json", b"{}"))
    )
    rig.restart()
    rig.driver.run_until_idle()
    assert len(rig.monitor.messages) == offset
    rig.until(lambda: len(rig.monitor.messages) > offset)
    records = [r for r in trace(rig.store, task) if r["seq"] > last]
    kinds = [r["kind"] for r in records]
    assert (
        kinds.index("lookup_read")
        < kinds.index("execution_read")
        < kinds.index("brief_delivery")
    )
    refresh = rig.monitor.messages[-1]
    assert refresh["producer"]["boot_id"] == first["producer"]["boot_id"]
    assert (
        refresh["brief_id"] == first["brief_id"]
        and refresh["content_digest"] == first["content_digest"]
    )


def test_briefs_restart_finishes_ended_phase(rig):
    task = rig.start()

    def crash(point):
        if point == "before_phase_end":
            raise RuntimeError("restart")

    rig.executor.cut = crash
    import pytest

    with pytest.raises(RuntimeError, match="restart"):
        rig.until(lambda: False)
    assert rig.api.query_task("operator", task)["state"] == "SUCCESS"
    assert not any(m.get("operation") for m in rig.monitor.messages)
    rig.restart()
    rig.driver.run_until_idle()
    assert [m["operation"] for m in rig.monitor.messages if "operation" in m] == ["END"]
