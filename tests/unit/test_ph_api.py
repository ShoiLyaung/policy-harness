import pytest


def test_api_identity_and_events(rig):
    r = rig
    assert r.api.submit_task("user", "submit", r.intent).task_id == r.task
    with pytest.raises(ValueError):
        r.api.submit_task("user", "submit", {**r.intent, "target": "other"})
    with pytest.raises(PermissionError):
        r.api.cancel_task("other", r.task, "cancel")
    events = r.api.stream_task_events("user", r.task)
    for _ in range(2):
        assert r.api.cancel_task("user", r.task, "cancel") == "REGISTERED"
    assert [
        e["kind"]
        for e in r.api.stream_task_events("user", r.task, events[-1]["cursor"])
    ] == ["cancel_registered"]
    r.driver.run_until_idle()
    assert r.provider.activations == 0


def test_cancel_settles_and_releases_for_second_task(rig_factory):
    from policy_harness.plan import PlanGraph, PlanNode

    from .test_ph_crash_matrix import restart
    from .test_ph_reconcile import frozen

    r = rig_factory(
        lambda _: {
            "primary": PlanGraph(
                (
                    PlanNode(
                        "move",
                        "sim.move_unloaded",
                        "sim/approach@1",
                        {"target_id": "cup.red", "destination_id": "shelf"},
                    ),
                ),
                "move",
                "sim/approach@1",
            )
        }
    )
    row = frozen(r)
    r.driver.step()
    r.api.cancel_task("user", r.task, "cancel")
    r.driver.run_until_idle()
    restart(r)
    r.clock.advance(10_000_000)
    r.driver.run_until_idle()
    assert (
        r.store.db.execute(
            "SELECT state FROM attempts WHERE inv=?", (row["inv"],)
        ).fetchone()[0]
        == "RECONCILED"
    )
    assert any(
        m.get("operation") == "REVOKE" and m["phase"]["invocation_id"] == row["inv"]
        for m in r.monitor.messages
    )
    assert (
        r.store.db.execute(
            "SELECT closed FROM briefs WHERE inv=?", (row["inv"],)
        ).fetchone()[0]
        == 1
    )
    r.api.cancel_task("user", r.task, "another")
    assert r.store.db.execute("SELECT COUNT(*) FROM cancel_intents").fetchone()[0] == 1
    second = r.api.submit_task("user", "second", r.intent).task_id
    r.driver.run_until_idle()
    assert r.store.task(second)["state"] == "SUCCESS" and r.provider.activations == 2


def test_cancel_withdraws_frozen_and_checks_identity(rig):
    from .test_ph_reconcile import frozen

    r = rig
    frozen(r)
    for principal, key in [("", "key"), ("user", "")]:
        with pytest.raises(ValueError):
            r.api.cancel_task(principal, r.task, key)
    r.api.cancel_task("user", r.task, "key")
    assert r.store.db.execute("SELECT state FROM attempts").fetchone()[0] == "WITHDRAWN"
    assert not r.store.db.execute("SELECT 1 FROM cancel_intents").fetchone()
