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
