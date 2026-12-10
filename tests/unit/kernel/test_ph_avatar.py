from policy_harness.kernel import Replan

from ..fakes.faults import lost


def test_inventory_verification_replans(avatar):
    assert not avatar.store.assembly.modules
    avatar.s1.auto_finish = False
    avatar.start()
    avatar.until(lambda: avatar.s0.activations)
    (eid,) = avatar.s1.executions
    avatar.s1.finish(eid)
    avatar.world.items.clear()  # The independent inventory query contradicts success.
    avatar.until(
        lambda: avatar.api.query_task("operator", avatar.task)["goal_revision"] == 2
    )
    avatar.s1.auto_finish = True
    avatar.until(
        lambda: avatar.api.query_task("operator", avatar.task)["state"] == "SUCCESS"
    )
    assert len(avatar.s0.activations) == 2 and avatar.world.items == {"coin"}
    assert (avatar.s0.controller_epoch, avatar.s0.protection_epoch) == (1, 1)
    avatar.s0.reconnect()
    assert (avatar.s0.controller_epoch, avatar.s0.protection_epoch) == (2, 1)
    avatar.s0.stop()
    assert (avatar.s0.controller_epoch, avatar.s0.protection_epoch) == (2, 2)


def test_terminal_wins_cancel_race(avatar):
    avatar.s1.auto_finish = False
    avatar.start()
    avatar.until(lambda: avatar.s0.activations)
    (eid,) = avatar.s1.executions
    avatar.s1.finish(eid)
    replan = avatar.harness.services.bindings.require(Replan)
    with avatar.store.transaction() as tx:
        assert replan(tx, avatar.task, 1, {"kind": "correction"}, avatar.intent)
    assert avatar.lanes.run("core.send_cancel")
    assert avatar.s1.executions[eid]["cancel"]["state"] == "TOO_LATE"
    assert avatar.api.query_task("operator", avatar.task)["effects"] == []
    avatar.s1.auto_finish = True
    avatar.until(
        lambda: avatar.api.query_task("operator", avatar.task)["state"] == "SUCCESS"
    )


def test_lost_create_receipt_keeps_frozen_identity(avatar):
    avatar.s1.faults["createExecution"].append(("after", lost()))
    attempt = avatar.start_frozen()
    avatar.driver.run_until_idle()
    assert tuple(avatar.store.one("SELECT view,admission,eid FROM attempts")) == (
        "UNKNOWN",
        None,
        None,
    )
    assert avatar.s0.activations == [attempt["inv"]]
    lookup = avatar.client.lookup(
        attempt["inv"], body_id="player", resource_ids=["hands", "bag"]
    )
    assert lookup.value["status"] == "ADMITTED"
    assert [req.op for req in avatar.s1.calls].count("createExecution") == 1
