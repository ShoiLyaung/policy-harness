import json


def test_outbox_freeze_before_send(rig):
    r = rig
    while not (row := r.store.db.execute("SELECT * FROM attempts").fetchone()):
        assert r.driver.step()
    assert r.trace == []
    assert (
        json.loads(row["brief"])["phase"]["invocation_id"]
        == json.loads(row["invocation"])["invocation_id"]
    )
    r.clock.advance(1_000_000_000)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
    assert r.provider.activations == 0
