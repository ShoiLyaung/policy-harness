import pytest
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
    assert int(refreshes[-1]["sent_at"]["t"]) > int(first["sent_at"]["t"])
    rig.s1.auto_finish = True
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    rig.driver.run_until_idle()
    assert [m["operation"] for m in rig.monitor.messages if "operation" in m] == ["END"]


def test_briefs_restart_finishes_ended_phase(rig):
    task = rig.start()

    def crash(point):
        if point == "before_phase_end":
            raise RuntimeError("restart")

    rig.faults.cut = crash
    import pytest

    with pytest.raises(RuntimeError, match="restart"):
        rig.until(lambda: False)
    assert rig.api.query_task("operator", task)["state"] == "SUCCESS"
    assert not any(m.get("operation") for m in rig.monitor.messages)
    rig.restart()
    rig.driver.run_until_idle()
    assert [m["operation"] for m in rig.monitor.messages if "operation" in m] == ["END"]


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
    assert int(first["sent_at"]["t"]) == int(original["issued_at"]["t"]) + 50
    assert (
        int(second["sent_at"]["t"])
        == rig.clock.now().t
        < int(second["valid_until"]["t"])
    )
    for msg in (first, second):
        assert all(
            msg[k] == original[k]
            for k in ("issued_at", "command_seq", "brief_id", "content_digest")
        )
    assert len(rig.s0.activations) == 1


def test_legacy_frozen_end_replays_original_control(rig):
    import json

    rig.start()
    rig.until(lambda: any(m.get("operation") == "END" for m in rig.monitor.messages))
    original = rig.store.one("SELECT message FROM brief_deliveries ORDER BY seq DESC")[
        0
    ]
    with rig.store.transaction() as tx:
        # d0720e6 could freeze a CLOSED outbox after END had already been delivered.
        tx.db.execute("UPDATE outbox SET frozen=1")
        tx.db.execute("ALTER TABLE brief_deliveries RENAME TO newer_deliveries")
        tx.db.execute(
            "CREATE TABLE brief_deliveries(seq INTEGER PRIMARY KEY AUTOINCREMENT, inv TEXT REFERENCES attempts, message BLOB)"
        )
        tx.db.execute(
            "INSERT INTO brief_deliveries SELECT seq,inv,message FROM newer_deliveries"
        )
        tx.db.execute("DROP TABLE newer_deliveries")
    rig.restart()
    sent = []
    rig.monitor.push = sent.append
    rig.driver.run_until_idle()
    assert sent == [original] and json.loads(original)["operation"] == "END"
    rig.restart()
    rig.driver.run_until_idle()
    assert sent == [original]
