from ...fakes.modules.interrupts import confirm, segment


def test_second_retention_gap_advances_active_segment_after_restart(rig, example):
    a = rig.start()
    b = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    key = ("monitor.local", rig.monitor.boot)
    first = rig.inbox.open_gap(a, *key, 3, 3)
    second = rig.inbox.open_gap(b, *key, 3, 3)
    segment(rig, a, example)
    confirm(rig, b)
    assert rig.inbox.complete_gap()
    assert rig.inbox.open_gap(a, *key, 6, 6) == first
    rig.restart()
    rig.monitor.sequence = 5
    obs = {
        **example("observation.utterance-new-request"),
        "observation_id": "obs.retained.six",
    }
    rig.inbox.ingest(key[0], a, rig.monitor.publish(a, obs, deliver=False))
    assert (
        rig.store.one("SELECT processed FROM inbox WHERE uid='obs.retained.six'")[0]
        == 1
    )
    confirm(rig, a)
    assert rig.inbox.complete_gap()
    assert tuple(
        rig.store.one(
            "SELECT baseline,processed,state FROM resync_checkpoints WHERE id=?",
            (first,),
        )
    ) == (5, 6, "ACTIVE")
    assert tuple(
        rig.store.one(
            "SELECT baseline,processed FROM resync_checkpoints WHERE id=?", (second,)
        )
    ) == (2, 3)
