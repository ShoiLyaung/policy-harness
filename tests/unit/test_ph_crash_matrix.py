import multiprocessing
import os

import pytest
from policy_harness.audit import trace


class SimulatedCrash(Exception):
    pass


@pytest.mark.parametrize(
    "point",
    [
        "before_attempt_commit",
        "after_attempt_commit",
        "after_brief_push",
        "after_send_intent",
        "after_create",
        "before_admission_commit",
        "after_execution_ingest",
        "after_terminal_commit",
    ],
)
def test_crash_matrix_reopen(rig, point):
    task = rig.start()

    def cut(name):
        if name == point or (
            point == "after_terminal_commit"
            and name == "after_execution_ingest"
            and rig.store.one("SELECT 1 FROM attempts WHERE state='VERIFY'")
        ):
            raise SimulatedCrash

    rig.executor.cut = cut
    with pytest.raises(SimulatedCrash):
        if point == "after_terminal_commit":
            rig.until(lambda: False)
        else:
            rig.driver.run_until_idle()

    def frozen_rows():
        return [
            tuple(row)
            for row in rig.store.rows(
                "SELECT o.inv,o.key,o.payload,b.payload FROM outbox o JOIN briefs b USING(inv)"
            )
        ]

    expected = int(point != "before_attempt_commit")
    rows = frozen_rows()
    assert (
        len(rows)
        == rig.store.one("SELECT count(*) FROM attempts")[0]
        == rig.store.one("SELECT count(*) FROM briefs")[0]
        == expected
    )
    rig.restart()
    rig.driver.run_until_idle()
    if point == "after_send_intent":
        assert (
            not rig.s0.activations
            and rig.store.one("SELECT view FROM attempts")[0] == "UNKNOWN"
        )
    else:
        rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
        assert len(rig.s0.activations) == 1
    assert len(frozen_rows()) == 1
    if expected:
        assert frozen_rows() == rows


def test_crash_matrix_process_exit(rig):
    rig.start()
    rig.driver.plan()
    rig.driver.plan()
    rig.driver.graph()
    rig.store.close()

    def child():
        rig.connect()

        def exit_at(point):
            if point == "after_send_intent":
                os._exit(73)

        rig.executor.cut = exit_at
        rig.executor.send()

    proc = multiprocessing.get_context("fork").Process(target=child)
    proc.start()
    proc.join(10)
    assert proc.exitcode == 73
    rig.connect()
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    assert any(
        r["kind"] == "lookup_read" and r["data"]["status"] == "ABSENT"
        for r in trace(rig.store, rig.task)
    )


def test_crash_matrix_cancel_merge(rig):
    task = rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: bool(rig.s0.activations))
    rig.api.cancel_task("operator", task, "cancel")

    def cut(point):
        if point == "after_cancel":
            raise SimulatedCrash

    rig.executor.cut = cut
    with pytest.raises(SimulatedCrash):
        rig.driver.run_until_idle()
    before = rig.store.one("SELECT key FROM cancel_intents")[0]
    rig.restart()
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT key FROM cancel_intents")[0] == before
    assert len(rig.s1.cancel_keys) == 1


@pytest.mark.parametrize("cut", ["control_persisted", "control_pushed"])
def test_control_outbox_replays_identical_bytes(rig, monkeypatch, cut):
    import json

    rig.start()
    sent = []
    applied = set()
    push = rig.monitor.push

    def at_sink(raw):
        message = json.loads(raw)
        if "operation" in message:
            sent.append(raw)
            if len(sent) == 1 and cut == "control_persisted":
                raise SimulatedCrash
            if message["message_id"] not in applied:
                push(raw)
                applied.add(message["message_id"])
            if len(sent) == 1:
                raise SimulatedCrash
        else:
            push(raw)

    monkeypatch.setattr(rig.monitor, "push", at_sink)
    with pytest.raises(SimulatedCrash):
        rig.until(lambda: False)
    persisted = rig.store.one("SELECT message FROM brief_deliveries ORDER BY seq DESC")[
        0
    ]
    assert (
        persisted == sent[0] and rig.store.one("SELECT state FROM briefs")[0] == "ENDED"
    )
    rig.restart()
    rig.driver.run_until_idle()
    assert sent == [persisted, persisted]
    assert applied == {json.loads(persisted)["message_id"]}
    a = rig.store.one("SELECT * FROM attempts")
    rig.briefs.deliver(a, "REVOKE")
    assert sent == [persisted, persisted]
    assert any(
        e["kind"] == "control_superseded" and e["data"]["operation"] == "REVOKE"
        for e in trace(rig.store, rig.task)
    )


def test_known_deadline_no_send_retires_reservation(rig):
    a = rig.start_frozen()
    rig.executor.cut = lambda p: (
        rig.clock.advance(2_000_000_000) if p == "after_send_intent" else None
    )
    rig.driver.run_until_idle()
    assert not any(
        r.op in ("createExecution", "lookupInvocation") for r in rig.s1.calls
    )
    assert (
        rig.store.one("SELECT state FROM attempts WHERE inv=?", (a["inv"],))[0]
        == "BLOCKED"
    )
    assert any(e["kind"] == "withdrawn_unsent" for e in trace(rig.store, rig.task))
    rig.restart()
    rig.driver.run_until_idle()
    assert not any(r.op == "lookupInvocation" for r in rig.s1.calls)


def test_cancel_before_create_handoff_does_not_create(rig, monkeypatch):
    rig.start_frozen()

    resolve = rig.executor.resolve

    def cancel_after_validation(*args):
        bound = resolve(*args)
        rig.api.cancel_task("operator", rig.task, "handoff")
        return bound

    monkeypatch.setattr(rig.executor, "resolve", cancel_after_validation)
    rig.driver.run_until_idle()
    assert not any(
        r.op in ("createExecution", "lookupInvocation") for r in rig.s1.calls
    )
    assert rig.store.one("SELECT state FROM attempts")[0] == "BLOCKED"
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
    assert rig.monitor.messages[-1]["operation"] == "REVOKE"


@pytest.mark.parametrize(
    "cancel_first", [True, False], ids=["cancel-first", "handoff-first"]
)
def test_create_cancel_order_across_connections(rig, monkeypatch, cancel_first):
    from concurrent.futures import ThreadPoolExecutor

    from policy_harness.api import CoreAPI
    from policy_harness.store import Store

    rig.start_frozen()
    observed = []

    def cancel():
        other = Store.open(rig.path)
        try:
            CoreAPI(other, contracts=rig.contracts).cancel_task(
                "operator", rig.task, "other-connection"
            )
            assert not any(r.op == "createExecution" for r in rig.s1.calls)
            return tuple(
                other.one(
                    "SELECT a.state,o.frozen FROM attempts a JOIN outbox o USING(inv)"
                )
            )
        finally:
            other.close()

    with ThreadPoolExecutor(max_workers=1) as pool:

        def register():
            observed.append(pool.submit(cancel).result(timeout=5))

        if cancel_first:
            resolve = rig.executor.resolve

            def cancel_after_validation(*args):
                bound = resolve(*args)
                register()
                return bound

            monkeypatch.setattr(rig.executor, "resolve", cancel_after_validation)
        else:
            rig.executor.cut = lambda point: (
                register() if point == "after_send_intent" else None
            )
        rig.executor.send()
    assert observed == [(("BLOCKED" if cancel_first else "CREATE_POSSIBLY_SENT"), 1)]
    rig.driver.run_until_idle()
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert len(rig.s0.activations) == int(not cancel_first)
    assert sum(r.op == "cancelExecution" for r in rig.s1.calls) == int(not cancel_first)
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
    assert [m["operation"] for m in rig.monitor.messages if "operation" in m] == [
        "REVOKE"
    ]


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_invalid_live_block_and_revoke_are_atomic(rig, boundary):
    import sqlite3

    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    rig.s0.protection_epoch += 1
    if boundary == "before_commit":
        staged = []
        rig.store.db.create_function(
            "observe_invalidation",
            2,
            lambda state, frozen: staged.append((state, frozen)),
        )
        rig.store.db.execute(
            "CREATE TEMP TRIGGER crash_after_invalidation AFTER INSERT ON task_events WHEN NEW.kind='dispatch_denied' BEGIN "
            "SELECT observe_invalidation((SELECT state FROM nodes), (SELECT frozen FROM outbox)); "
            "SELECT RAISE(ABORT,'crash before commit'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="crash before commit"):
            rig.driver.poll()
        assert staged == [("BLOCKED", 1)]
        assert rig.store.one("SELECT state FROM nodes")[0] == "WAIT"
        assert not rig.store.one("SELECT frozen FROM outbox")[0]
    else:

        def cut(point):
            if point == "after_execution_ingest":
                raise SimulatedCrash

        rig.executor.cut = cut
        with pytest.raises(SimulatedCrash):
            rig.driver.poll()
        assert rig.store.one("SELECT frozen FROM outbox")[0]
        assert rig.store.one("SELECT state FROM nodes")[0] == "BLOCKED"
    rig.restart()
    rig.driver.run_until_idle()
    assert [m.get("operation") for m in rig.monitor.messages] == [None, "REVOKE"]
