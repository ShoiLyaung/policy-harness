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
