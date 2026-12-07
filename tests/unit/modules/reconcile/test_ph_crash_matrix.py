import multiprocessing
import os

from policy_harness.audit import trace


def test_crash_matrix_process_exit(rig):
    rig.start()
    rig.lanes.run("core.plan")
    rig.lanes.run("core.plan")
    rig.lanes.run("core.graph")
    rig.store.close()

    def child():
        rig.connect()

        def exit_at(point):
            if point == "after_send_intent":
                os._exit(73)

        rig.faults.cut = exit_at
        rig.dispatch.send()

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
