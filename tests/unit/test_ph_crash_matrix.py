import multiprocessing
import os

import pytest
from policy_harness.api import CoreAPI
from policy_harness.driver import Driver
from policy_harness.executor import Executor
from policy_harness.runtime import IdSource
from policy_harness.store import Store

from .test_ph_reconcile import frozen


class SimulatedCrash(Exception):
    pass


def restart(r):
    r.store.db.close()
    r.store = Store(r.path, IdSource(1))
    from policy_harness.s1.client import CoreExecutionClient

    r.client = CoreExecutionClient(
        r.client.operations,
        r.client.transport,
        r.client.policy,
        freeze_mutation=r.store.freeze_mutation,
    )
    r.executor = Executor(
        r.store, r.client, r.executor.resolver, r.executor.briefs, r.world, r.clock
    )
    r.driver = Driver(r.executor, r.planner)
    r.api = CoreAPI(r.store)


@pytest.mark.parametrize(
    "cut",
    [
        "before_freeze_commit",
        "after_freeze_commit",
        "after_brief",
        "after_send_intent",
        "before_admission_commit",
        "after_terminal_commit",
    ],
)
def test_crash_matrix_restart(rig, cut):
    r = rig

    def crash(point):
        if point == cut:
            raise SimulatedCrash(point)

    r.executor.crash = crash
    with pytest.raises(SimulatedCrash):
        r.driver.run_until_idle()
    before = list(r.store.db.execute("SELECT inv,key,invocation,brief FROM attempts"))
    expected_before = int(cut != "before_freeze_commit")
    assert len(before) == expected_before
    assert (
        r.store.db.execute("SELECT COUNT(*) FROM briefs").fetchone()[0]
        == expected_before
    )
    restart(r)
    r.driver.run_until_idle()
    after = list(r.store.db.execute("SELECT inv,key,invocation,brief FROM attempts"))
    if expected_before:
        assert list(before[0]) == list(after[0])
    assert len(after) == 1
    if cut == "after_send_intent":
        assert r.provider.activations == 0
        assert (
            "lookupInvocation" in r.provider.calls
            and "createExecution" not in r.provider.calls
        )
    else:
        assert r.provider.activations == 1
        assert r.store.task(r.task)["state"] == "SUCCESS"


def test_crash_matrix_process_exit(rig):
    r = rig
    frozen(r)

    def child():
        restart(r)

        def cut(point):
            if point == "after_send_intent":
                os._exit(77)

        r.executor.crash = cut
        r.driver.step()

    process = multiprocessing.get_context("fork").Process(target=child)
    process.start()
    process.join(10)
    assert process.exitcode == 77
    restart(r)
    assert r.driver.step()
    assert r.provider.calls == ["lookupInvocation"] and r.provider.activations == 0


def test_crash_matrix_cancel_effect_before_commit(rig, monkeypatch):
    r = rig
    a = frozen(r)
    assert r.driver.step()
    r.api.cancel_task("user", r.task, "c")

    def cut(*args):
        raise SimulatedCrash("before cancel projection commit")

    monkeypatch.setattr(r.store, "apply_execution", cut)
    with pytest.raises(SimulatedCrash):
        r.driver.step()
    winner = r.provider.executions["exec." + a["inv"]]["cancel"].copy()
    restart(r)
    assert r.driver.step()
    assert r.provider.calls.count("cancelExecution") == 1
    import json

    doc = json.loads(r.store.db.execute("SELECT latest FROM attempts").fetchone()[0])
    assert (
        doc["cancel"]["state"] == "COMPLETED"
        and doc["cancel"]["accepted_at"] == winner["accepted_at"]
    )
    assert r.provider.activations == 1


@pytest.mark.parametrize("cut", ["control_persisted", "control_pushed"])
def test_control_outbox_replays_identical_bytes(rig, cut):
    r = rig

    def crash(point):
        if point == cut:
            raise SimulatedCrash(point)

    r.executor.crash = crash
    with pytest.raises(SimulatedCrash):
        r.driver.run_until_idle()
    pending = r.store.db.execute("SELECT * FROM control_outbox").fetchone()
    assert (
        pending["delivered"] == 0
        and r.store.db.execute("SELECT closed FROM briefs").fetchone()[0] == 1
    )
    import json

    assert json.loads(pending["payload"])["message_id"] == pending["message_id"]
    restart(r)
    sent = []
    push = r.monitor.push

    def capture(body):
        sent.append(body)
        push(body)

    r.monitor.push = capture
    r.driver.run_until_idle()
    assert sent == [pending["payload"]]
    assert r.monitor.applied_controls == {pending["message_id"]}
    assert r.store.db.execute("SELECT delivered FROM control_outbox").fetchone()[0] == 1
    with r.store.transaction():
        r.store.queue_control(pending["inv"], "REVOKE")
    r.driver.run_until_idle()
    assert sent == [pending["payload"]]
    audit = r.api.stream_task_events("user", r.task)[-1]
    assert (
        audit["kind"] == "control_superseded" and audit["data"]["operation"] == "REVOKE"
    )


@pytest.mark.parametrize("boundary", ["before_queue", "after_commit"])
def test_invalid_live_block_and_revoke_are_atomic(rig, monkeypatch, boundary):
    r = rig
    frozen(r)
    r.driver.step()
    r.provider.auto_finish = False
    r.s0.epoch += 1
    queue = r.store.queue_control

    def cut_queue(inv, op):
        if op == "REVOKE":
            raise SimulatedCrash
        queue(inv, op)

    def cut_commit(point):
        if point == "after_invalid_live_commit":
            raise SimulatedCrash

    if boundary == "before_queue":
        monkeypatch.setattr(r.store, "queue_control", cut_queue)
    else:
        r.executor.crash = cut_commit
    with pytest.raises(SimulatedCrash):
        r.driver.step()
    assert r.store.task(r.task)["state"] == (
        "ACTIVE" if boundary == "before_queue" else "BLOCKED"
    )
    restart(r)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
    assert r.monitor.messages[-1].get("operation") == "REVOKE"


def test_known_deadline_no_send_retires_reservation(rig):
    r = rig
    a = frozen(r)

    def delay(point):
        if point == "after_send_intent":
            r.clock.advance(1_000_000_000)

    r.executor.crash = delay
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "BLOCKED"
    assert (
        r.store.db.execute(
            "SELECT state FROM attempts WHERE inv=?", (a["inv"],)
        ).fetchone()[0]
        == "WITHDRAWN"
    )
    assert (
        "createExecution" not in r.provider.calls
        and "lookupInvocation" not in r.provider.calls
    )
    assert any(
        e["kind"] == "withdrawn_unsent"
        for e in r.api.stream_task_events("user", r.task)
    )
    restart(r)
    r.driver.run_until_idle()
    assert "lookupInvocation" not in r.provider.calls


def test_cancel_before_create_handoff_does_not_create(rig):
    r = rig
    frozen(r)

    def register_cancel(point):
        if point == "before_create_handoff":
            r.api.cancel_task("user", r.task, "cancel-at-handoff")

    r.executor.crash = register_cancel
    r.driver.run_until_idle()
    assert r.provider.calls == []
    assert r.store.db.execute("SELECT state FROM attempts").fetchone()[0] == "WITHDRAWN"
    assert r.store.task(r.task)["state"] == "CANCEL_SETTLED"
    assert r.monitor.messages[-1]["operation"] == "REVOKE"


@pytest.mark.parametrize(
    "cancel_first", [True, False], ids=["cancel-first", "handoff-first"]
)
def test_create_cancel_order_across_connections(rig, monkeypatch, cancel_first):
    from concurrent.futures import ThreadPoolExecutor

    r = rig
    a = frozen(r)

    def cancel_on_other_connection():
        other = Store(r.path, IdSource(92))
        try:
            CoreAPI(other).cancel_task("user", r.task, "concurrent-cancel")
            assert not r.provider.exchanges
            return tuple(
                other.db.execute("SELECT inv,state FROM cancel_intents").fetchall()
            )
        finally:
            other.db.close()

    observed = []
    with ThreadPoolExecutor(max_workers=1) as pool:

        def cancel():
            observed.append(pool.submit(cancel_on_other_connection).result(timeout=5))

        if cancel_first:
            # Pause after the advisory fence read, before the serialized handoff.
            check = r.executor.check_fences
            checks = []

            def pause(inv):
                check(inv)
                checks.append(inv)
                if len(checks) == 2:
                    cancel()

            monkeypatch.setattr(r.executor, "check_fences", pause)
        else:
            r.executor.crash = lambda point: (
                cancel() if point == "after_send_intent" else None
            )
        r.driver.step()
    assert len(observed) == 1
    if cancel_first:
        assert not r.provider.exchanges
        assert not observed[0]
        assert (
            r.store.db.execute("SELECT state FROM attempts").fetchone()[0]
            == "WITHDRAWN"
        )
        assert (
            r.store.db.execute(
                "SELECT operation FROM brief_controls WHERE inv=?", (a["inv"],)
            ).fetchone()[0]
            == "REVOKE"
        )
    else:
        assert [tuple(row) for row in observed[0]] == [(a["inv"], "QUEUED")]
        assert r.provider.calls == ["createExecution"] and r.provider.activations == 1
        r.driver.run_until_idle()
        r.clock.advance(11_000_000)
        r.driver.run_until_idle()
        assert (
            "cancelExecution" in r.provider.calls
            and r.store.task(r.task)["state"] == "CANCEL_SETTLED"
        )
