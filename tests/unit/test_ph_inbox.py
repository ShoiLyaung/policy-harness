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


def test_inbox_unknown_baseline_waits_for_actual_scope(rig, attach_inbox, example):
    from .test_ph_reconcile import frozen

    r = rig
    frozen(r)
    inbox = attach_inbox(r)
    msg = example("event.baseline-fall-idle")
    p = msg["producer"]
    inbox.subscribe(p["id"], p["boot_id"], p["sequence"] - 1)
    inbox.ingest(r.task, p["id"], msg)
    r.driver.run_until_idle()
    assert (
        r.provider.activations == 0
        and not r.store.db.execute("SELECT 1 FROM cancel_intents").fetchone()
    )
    receipt = r.s0.protect(
        {
            "level": "STOP_LATCHED",
            "event_ref": msg["event_id"],
            "protection_id": msg["protection_ref"],
            "scope": msg["scope"],
        }
    )
    inbox.ingest_protection(r.task, r.s0.source["id"], receipt)
    assert not r.store.db.execute("SELECT 1 FROM baseline_holds").fetchone()


@pytest.mark.parametrize("reverse", [False, True])
def test_contiguous_fence_then_reevaluate_still_resyncs(
    rig, attach_inbox, example, reverse
):
    from policy_harness.inbox import Confirmation

    r = rig
    inbox = attach_inbox(r)
    r.monitor.start_stream(sequence=15)
    inbox.subscribe(r.monitor.producer, r.monitor.boot, 15)
    obs = example("observation.utterance-new-request")
    obs["observation_id"] = "obs.asr.01"
    inbox.ingest(r.task, r.monitor.producer, r.monitor.publish(obs))
    correction = example("event.user-correction-interrupt")
    correction["scope"]["task_id"] = r.task
    correction["detection"]["phase_contexts"][0]["task_id"] = r.task
    correction = r.monitor.publish(correction)
    reevaluate = deepcopy(correction)
    del reevaluate["protection_ref"]
    reevaluate.update(kind="world/review", event_id="review", domain="WORLD")
    reevaluate["interrupt"].update(reason_code="world/review", disposition="REEVALUATE")
    reevaluate = r.monitor.publish(reevaluate)
    for msg in [reevaluate, correction] if reverse else [correction, reevaluate]:
        inbox.ingest(r.task, r.monitor.producer, msg)
        if reverse and msg is reevaluate:
            assert r.store.task(r.task)["state"] == "PLANNING"
    assert r.store.task(r.task)["state"] == "FENCED"
    r.inputs.confirmations[r.task] = Confirmation(
        "user", r.task, 1, "obs.asr.01", r.intent
    )
    assert inbox.complete_resync(r.task)


@pytest.mark.parametrize("state", ["SUCCESS", "FAILED", "CANCEL_REGISTERED"])
@pytest.mark.parametrize("disposition", ["REEVALUATE", "CANCEL_AFFECTED"])
def test_inbox_preserves_protected_task_states(
    rig, attach_inbox, example, state, disposition
):
    r = rig
    inbox = attach_inbox(r)
    msg = example("event.user-correction-interrupt")
    msg["scope"]["task_id"] = r.task
    msg["detection"]["phase_contexts"][0]["task_id"] = r.task
    if disposition == "REEVALUATE":
        msg.pop("protection_ref")
        msg.update(kind="world/review", domain="WORLD")
        msg["interrupt"].update(reason_code="world/review", disposition=disposition)
    p = msg["producer"]
    inbox.subscribe(p["id"], p["boot_id"], p["sequence"] - 1)
    with r.store.transaction():
        r.store.db.execute("UPDATE tasks SET state=? WHERE id=?", (state, r.task))
    inbox.ingest(r.task, p["id"], msg)
    assert r.store.task(r.task)["state"] == state


def test_completed_gap_stops_replay_crash_hook(rig, attach_inbox, example):
    from policy_harness.inbox import Confirmation

    r = rig
    inbox = attach_inbox(r)
    r.monitor.start_stream(sequence=1)
    inbox.subscribe(r.monitor.producer, r.monitor.boot, 0)
    inbox.open_gap(r.task, r.monitor.producer, r.monitor.boot, 2, 1)
    r.inputs.confirmations[r.task] = Confirmation(
        "user", r.task, 1, "trusted.confirmation", r.intent
    )
    assert inbox.complete_resync(r.task)
    calls = []
    r.executor.crash = calls.append
    inbox.ingest(
        r.task,
        r.monitor.producer,
        r.monitor.publish(example("observation.utterance-new-request")),
    )
    assert "during_gap_replay" not in calls


def test_runtime_writes_use_immediate_transactions(rig, attach_inbox):
    r = rig
    statements = []
    r.store.db.set_trace_callback(statements.append)
    attach_inbox(r).subscribe("monitor.local", "boot", 0)
    r.driver.run_until_idle()
    r.store.event(r.task, "probe", {})
    with r.store.transaction():
        inv = r.store.db.execute("SELECT inv FROM attempts").fetchone()[0]
        r.store.queue_control(inv, "REVOKE")
    r.driver.run_until_idle()
    active = False
    for sql in statements:
        command = sql.strip().split()[0].upper()
        if command == "BEGIN":
            assert sql == "BEGIN IMMEDIATE"
            active = True
        elif command in ("COMMIT", "ROLLBACK"):
            active = False
        elif command in ("INSERT", "UPDATE", "DELETE", "REPLACE"):
            assert active, sql
    assert not active
