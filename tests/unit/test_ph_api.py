import pytest
from policy_harness.model import RevisionPending


def test_api_idempotency_and_scope(rig):
    task = rig.start()
    assert rig.start() == task
    with pytest.raises(ValueError, match="conflict"):
        rig.api.submit_task("operator", "request", {}, body="other")
    with pytest.raises(PermissionError):
        rig.api.cancel_task("other", task, "key")
    assert isinstance(
        rig.api.query_task("operator", task, min_revision=2), RevisionPending
    )
    events, cursor = rig.api.stream_task_events("operator", task)
    assert events[0]["kind"] == "task_accepted"
    assert rig.api.cancel_task("operator", task, "cancel") == "REGISTERED"
    assert rig.api.cancel_task("operator", task, "cancel") == "REGISTERED"
    page, _ = rig.api.stream_task_events("operator", task, cursor)
    assert [e["kind"] for e in page] == ["cancel_registered"]


def test_cancel_settles_and_releases_for_second_task(rig):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    first = rig.store.one("SELECT * FROM attempts")
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.driver.run_until_idle()
    rig.restart()
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"
    assert [
        (m["phase"]["invocation_id"], m["operation"])
        for m in rig.monitor.messages
        if "operation" in m
    ] == [(first["inv"], "REVOKE")]
    rig.api.cancel_task("operator", rig.task, "another")
    assert rig.store.one("SELECT count(*) FROM cancel_intents")[0] == 1
    rig.s1.auto_finish = True
    second = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.until(lambda: rig.api.query_task("operator", second)["state"] == "SUCCESS")
    assert len(rig.s0.activations) == 2


def test_cancel_withdraws_frozen_and_checks_identity(rig):
    rig.start_frozen()
    for principal, key in [("", "key"), ("operator", "")]:
        with pytest.raises(ValueError):
            rig.api.cancel_task(principal, rig.task, key)
    rig.api.cancel_task("operator", rig.task, "stop")
    assert rig.store.one("SELECT state FROM attempts")[0] == "BLOCKED"
    assert not rig.store.one("SELECT 1 FROM cancel_intents")


def test_presend_cancel_reaches_terminal_after_control(rig):
    rig.start_frozen()
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.driver.run_until_idle()
    assert [m["operation"] for m in rig.monitor.messages] == ["REVOKE"]
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
    assert not any(
        r.op in ("createExecution", "cancelExecution", "lookupInvocation")
        for r in rig.s1.calls
    )


def lost_cancel(rig):
    from policy_harness.contracts.operations import Advice, ErrorPolicy

    from .test_ph_reconcile import lost

    rig.start_frozen()
    rig.executor.send()
    rig.driver.poll()
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.s1.faults["cancelExecution"].append(("before", lost()))
    rig.client.policy = ErrorPolicy({("cancelExecution", 503): Advice(True, True)})
    rig.driver.run_until_idle()
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    record = next(iter(rig.s1.executions.values()))
    assert (record["state"], record["cancel"]["state"]) == ("SUCCEEDED", "NONE")


def test_lost_cancel_before_provider_reports_not_applied(rig):
    from policy_harness.audit import trace

    lost_cancel(rig)
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_NOT_APPLIED"
    assert rig.store.one("SELECT state FROM cancel_intents")[0] == "NOT_APPLIED"
    assert sum(r.op == "cancelExecution" for r in rig.s1.calls) == 1
    assert any(
        e["kind"] == "cancel_not_applied"
        and e["data"]["execution_state"] == "SUCCEEDED"
        for e in trace(rig.store, rig.task)
    )


def test_reopen_repairs_previously_misclassified_terminal_cancel(rig):
    lost_cancel(rig)
    with rig.store.transaction() as tx:
        tx.db.execute("UPDATE cancel_intents SET state='REGISTERED'")
        tx.db.execute("UPDATE tasks SET state='CANCEL_SETTLED'")
    rig.restart()
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_NOT_APPLIED"
    count = rig.store.one("SELECT count(*) FROM task_events")[0]
    rig.restart()
    assert rig.store.one("SELECT count(*) FROM task_events")[0] == count


@pytest.mark.parametrize("reopen", [False, True], ids=["poll", "startup"])
def test_terminal_get_settles_lost_stop(rig, reopen):
    from .test_ph_reconcile import lost

    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.s1.faults["cancelExecution"].append(("after", lost()))
    assert rig.driver.reconciler.cancel()
    assert rig.store.one("SELECT state FROM cancel_intents")[0] == "READ"
    assert rig.driver.poll() and rig.driver.verify()
    if reopen:
        with rig.store.transaction() as tx:
            tx.db.execute("UPDATE cancel_intents SET state='READ'")
        rig.restart()
    assert rig.store.one("SELECT state FROM cancel_intents")[0] == "REGISTERED"
    # An unavailable subsequent GET cannot hold the already-proven stop open.
    rig.s1.faults["getExecution"].append(("before", lost()))
    rig.driver.run_until_idle()
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
    assert rig.s1.faults["getExecution"]


@pytest.mark.parametrize(
    "change", ["execution-fence", "quarantined", "pending-control"]
)
def test_cancel_finalization_rechecks_local_evidence(rig, monkeypatch, change):
    from contextlib import closing

    from policy_harness.store import Store

    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    rig.api.cancel_task("operator", rig.task, "stop")
    assert rig.driver.reconciler.cancel() and rig.driver.poll() and rig.driver.verify()
    a = rig.store.one("SELECT * FROM attempts")
    assert a["state"] == "CLOSED" and a["view"] == "CURRENT"
    history = rig.s0.history
    interleaved = []
    with closing(Store.open(rig.path)) as other:

        def changed(ref):
            assert not rig.store.db.in_transaction
            with other.transaction() as tx:
                if change == "execution-fence":
                    tx.db.execute(
                        "INSERT INTO resource_fences(body,rid,cause_type,cause) VALUES(?,'RH','EXECUTION',?)",
                        (rig.s0.body_ref["body_id"], a["eid"]),
                    )
                elif change == "quarantined":
                    tx.db.execute(
                        "UPDATE attempts SET view='QUARANTINED' WHERE inv=?",
                        (a["inv"],),
                    )
                else:
                    tx.db.execute(
                        "UPDATE brief_deliveries SET pending=1 WHERE seq=(SELECT max(seq) FROM brief_deliveries)"
                    )
            interleaved.append(ref)
            return history(ref)

        monkeypatch.setattr(rig.s0, "history", changed)
        assert not rig.driver.finalize_cancel()
    assert (
        interleaved
        and rig.api.query_task("operator", rig.task)["state"] == "CANCEL_REQUESTED"
    )
    assert not rig.store.one("SELECT 1 FROM task_events WHERE kind='cancel_finalized'")
    # The previous implementation could already have published the premature projection.
    with rig.store.transaction() as tx:
        tx.db.execute(
            "UPDATE tasks SET state='CANCEL_SETTLED' WHERE task=?", (rig.task,)
        )
    rig.restart()
    assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_REQUESTED"


def test_unavailable_stop_history_does_not_block_other_task(rig, monkeypatch):
    from policy_harness.s1.port import TransportIOError

    rig.start_frozen()
    rig.executor.send()
    rig.api.cancel_task("operator", rig.task, "stop")
    assert rig.driver.reconciler.cancel() and rig.driver.poll() and rig.driver.verify()
    other = rig.api.submit_task(
        "operator", "other", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id

    calls = []

    def offline(ref):
        assert not rig.store.db.in_transaction
        calls.append(ref)
        raise TransportIOError("history unavailable")

    with monkeypatch.context() as unavailable:
        unavailable.setattr(rig.s0, "history", offline)
        rig.until(lambda: rig.store.one("SELECT 1 FROM graphs WHERE task=?", (other,)))
        assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_REQUESTED"
        assert len(calls) == 1
    rig.until(
        lambda: rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
    )
