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
    ],
)
def test_crash_matrix_reopen(rig, point):
    task = rig.start()

    def cut(name):
        if name == point:
            raise SimulatedCrash

    rig.executor.cut = cut
    with pytest.raises(SimulatedCrash):
        rig.driver.run_until_idle()
    rows = rig.store.rows("SELECT payload FROM outbox")
    assert len(rows) == len(rig.store.rows("SELECT * FROM briefs"))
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
    if rows:
        assert rows[0][0] == rig.store.one("SELECT payload FROM outbox")[0]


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
