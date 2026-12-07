import pytest


@pytest.mark.parametrize("slow_boundary", ["first_push", "send_intent_commit"])
def test_first_push_time_and_lease_recheck(rig, slow_boundary):
    import json

    rig.briefs.period, rig.briefs.lease = 5, 10
    rig.start_frozen()
    original = json.loads(rig.store.one("SELECT payload FROM briefs")[0])
    rig.clock.advance(50)
    if slow_boundary == "first_push":

        def delay():
            if len(rig.monitor.messages) == 1:
                rig.clock.advance(20)

        rig.monitor.on_push = delay
    else:
        rig.faults.cut = lambda p: (
            rig.clock.advance(20) if p == "after_send_intent" else None
        )
    rig.dispatch.send()
    assert len(rig.monitor.messages) == 2
    first, second = rig.monitor.messages
    assert first["sent_at"]["t"] == original["issued_at"]["t"] + 50
    assert second["sent_at"]["t"] == rig.clock.now().t < second["valid_until"]["t"]
    for msg in (first, second):
        assert all(
            msg[k] == original[k]
            for k in ("issued_at", "command_seq", "brief_id", "content_digest")
        )
    assert len(rig.s0.activations) == 1
