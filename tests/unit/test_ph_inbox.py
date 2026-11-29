from copy import deepcopy

import pytest


def test_inbox_contiguous_dedup_and_authentication(rig, attach_inbox, example):
    r = rig
    inbox = attach_inbox(r)
    r.monitor.start_stream()
    inbox.subscribe("monitor.local", "monitor.01", 0)
    one, two = (
        r.monitor.publish(example("observation.utterance-new-request"))
        for _ in range(2)
    )
    with pytest.raises(PermissionError):
        inbox.ingest(r.task, "other", one)
    inbox.ingest(r.task, "monitor.local", two)
    assert r.store.db.execute("SELECT cursor FROM producer_cursors").fetchone()[0] == 0
    inbox.ingest(r.task, "monitor.local", one)
    inbox.ingest(r.task, "monitor.local", two)
    assert r.store.db.execute("SELECT cursor FROM producer_cursors").fetchone()[0] == 2
    changed = deepcopy(two)
    changed["utterance"]["transcript"] = "different"
    with pytest.raises(ValueError, match="conflicting"):
        inbox.ingest(r.task, "monitor.local", changed)
    assert (
        len(
            [
                e
                for e in r.api.stream_task_events("user", r.task)
                if e["kind"] == "observation_ingested"
            ]
        )
        == 2
    )


def test_inbox_replay_cut_retains_freeze(rig, attach_inbox, example):
    from .test_ph_crash_matrix import SimulatedCrash, restart

    r = rig
    inbox = attach_inbox(r)
    r.monitor.start_stream(sequence=3)
    inbox.subscribe("monitor.local", "monitor.01", 1)
    inbox.open_gap(r.task, "monitor.local", "monitor.01", 4, 4)
    doc = r.monitor.publish(example("observation.utterance-new-request"))

    def fail(point):
        if point == "during_gap_replay":
            raise SimulatedCrash

    r.executor.crash = fail
    with pytest.raises(SimulatedCrash):
        inbox.ingest(r.task, "monitor.local", doc)
    restart(r)
    attach_inbox(r)
    assert r.store.task(r.task)["state"] == "FENCED"
    assert (
        r.store.db.execute("SELECT processed FROM resync_checkpoints").fetchone()[0]
        == 3
    )
    r.inbox.ingest(r.task, "monitor.local", doc)
    assert (
        r.store.db.execute("SELECT processed FROM resync_checkpoints").fetchone()[0]
        == 4
    )
