import pytest

from ..fakes.faults import lost


@pytest.mark.parametrize(
    "parallel", [False, True], ids=["single-terminal", "parallel-join"]
)
def test_each_proven_absence_resolves_and_task_success_is_verified(
    rig, monkeypatch, parallel
):
    from copy import deepcopy
    from dataclasses import replace

    from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

    one = PlanNode(
        "one",
        "sim.locate_candidates",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/located@1",
    )
    two = replace(
        one, id="two", params={"target_id": "shelf", "destination_id": "cup.red"}
    )
    nodes = (
        (one, two, replace(one, id="join", depends=("one", "two")))
        if parallel
        else (one,)
    )
    rig.intent["predicate"] = one.effect
    rig.planner = FixedPlanner({1: PlanGraph(nodes, nodes[-1].id)})
    rig.start_frozen()
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.dispatch.send()
    if parallel:
        # Unknown dispatches on main fence every shared resource, including OBSERVE.
        sensor = deepcopy(
            next(r for r in rig.s0.profile["resources"] if r["resource_id"] == "E")
        )
        sensor["resource_id"] = "camera.second"
        rig.s0.profile["resources"].append(sensor)
        rig.world.roles["camera"] = sensor["resource_id"]
        rig.s1.faults["createExecution"].append(("before", lost()))
    rig.driver.run_until_idle()
    rig.clock.advance(2_000_000_000)
    rig.reconcile.absence.excludes_prior = lambda *_: True
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT count(*) FROM attempts WHERE state='ABSENT'")[0] == (
        2 if parallel else 1
    )
    rig.restart()
    rig.world.retry_allowed = True
    measure = rig.world.measure
    with monkeypatch.context() as paused:

        def selective(task, revision, predicate, params):
            if predicate == "core/retry_permitted@1" and params == one.params:
                return rig.world.fact("UNKNOWN")
            return measure(task, revision, predicate, params)

        paused.setattr(rig.world, "measure", selective)
        if parallel:
            rig.until(
                lambda: (
                    rig.store.one("SELECT state FROM nodes WHERE node='two'")[0]
                    == "SUCCESS"
                )
            )
        rig.driver.run_until_idle()
        assert (
            rig.store.one("SELECT state FROM nodes WHERE node='one'")[0] == "REOBSERVE"
        )
        assert len(rig.s0.activations) == int(parallel)
    rig.restart()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    task = rig.api.query_task("operator", rig.task)
    assert all(n["state"] == "SUCCESS" for n in task["nodes"])
    final = [
        v
        for v in task["effects"]
        if v["subject_ref"] == {"kind": "TASK_REVISION", "id": rig.task}
    ]
    assert (
        len(final) == 1
        and final[0]["verdict"] == "SUCCESS"
        and final[0]["predicates"][0]["evidence_refs"]
    )


def test_delayed_cancel_read_cannot_reopen_closed_attempt(rig, monkeypatch):
    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.dispatch.send()
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.s1.faults["cancelExecution"].append(("after", lost()))
    assert rig.lanes.run("core.send_cancel")
    rig.clock.advance(rig.settings.poll_ns)
    exchange = rig.s1.exchange

    def in_flight(req):
        reply = exchange(req)
        if req.op == "getExecution":
            # Finish the ordinary poll and its verification while this read is in flight.
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            assert rig.lanes.run("core.poll") and rig.lanes.run("core.verify")
            assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"
        return reply

    monkeypatch.setattr(rig.s1, "exchange", in_flight)
    assert rig.lanes.run("core.cancel_read")
    assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"
    assert not rig.lanes.run("core.verify")
    assert rig.store.one("SELECT count(*) FROM verifications")[0] == 1
    assert len([m for m in rig.monitor.messages if "operation" in m]) == 1
    # Exercise the accepted-read path with a legacy CLOSED/READ row as well.
    with rig.store.transaction() as tx:
        tx.db.execute("UPDATE cancel_intents SET state='READ',due=0")
    assert rig.lanes.run("core.cancel_read")
    assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"


@pytest.mark.parametrize("response", ["uncertain-create", "pending-create"])
def test_late_create_reply_preserves_settled_stop(rig, monkeypatch, response):
    from contextlib import closing

    from policy_harness.store import Store

    rig.s1.auto_finish = False
    a = rig.start_frozen()
    rig.s1.pending = response == "pending-create"
    exchange = rig.s1.exchange

    def late(req):
        reply = exchange(req)
        if req.op == "createExecution":
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            if response == "pending-create":
                assert rig.s1.admit(a["inv"])["status"] == "ADMITTED"
            assert rig.reconcile.step()
            rig.api.cancel_task("operator", rig.task, "stop")
            assert (
                rig.lanes.run("core.send_cancel")
                and rig.lanes.run("core.poll")
                and rig.lanes.run("core.verify")
            )
            rig.driver.run_until_idle()
            assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
            if response == "uncertain-create":
                return lost()
        return reply

    monkeypatch.setattr(rig.s1, "exchange", late)
    assert rig.dispatch.send()
    with closing(Store.open(rig.path, assembly=rig.store.assembly)) as other:
        assert tuple(
            other.one(
                "SELECT a.state,a.view,a.admission,t.state FROM attempts a JOIN tasks t USING(task)"
            )
        ) == ("CLOSED", "CURRENT", "ADMITTED", "CANCEL_SETTLED")
    assert len(rig.s0.activations) == 1
