"""Regressions at dispatch, terminal accounting and restart boundaries."""

import json
from copy import deepcopy

import pytest
from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

from ..fakes.faults import lost


def start_cancel(rig):
    rig.s1.auto_finish = rig.s1.cancel_finish = False
    task = rig.start()
    rig.until(lambda: rig.s0.activations)
    rig.api.cancel_task("operator", task, "stop")
    rig.until(lambda: bool(rig.s1.cancel_keys))
    return next(iter(rig.s1.executions))


def test_settled_absence_survives_second_restart(rig):
    pick = rig.planner.graphs[1].nodes[0]
    blocked = PlanNode("later", "missing", {}, pick.effect, (pick.id,))
    rig.planner = FixedPlanner({1: PlanGraph((pick, blocked), "later")})
    rig.start()
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.driver.run_until_idle()
    rig.restart()
    rig.reconcile.absence.excludes_prior = lambda inv, body: True
    deadline = json.loads(rig.store.one("SELECT payload FROM outbox")[0])[
        "start_deadline"
    ]
    rig.clock.advance(int(deadline["t"]) + 1)
    rig.world.retry_allowed = True
    rig.until(
        lambda: (
            rig.store.one("SELECT state FROM nodes WHERE node='later'")[0] == "BLOCKED"
        )
    )
    starts = rig.s0.activations.copy()
    assert len(starts) == 1
    rig.restart()
    rig.reconcile.absence.excludes_prior = lambda inv, body: True
    rig.driver.run_until_idle()
    assert rig.s0.activations == starts
    assert rig.store.one("SELECT state FROM nodes WHERE node='pick'")[0] == "SUCCESS"


def test_accepted_cancel_fences_other_task_until_accounted(rig):
    eid = start_cancel(rig)
    claims = deepcopy(rig.s0.claims)
    rig.s0.claims.clear()
    other = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.driver.run_until_idle()
    assert rig.s1.executions[eid]["cancel"]["state"] == "ACCEPTED"
    assert len(rig.s0.activations) == 1
    rig.s0.claims.update(claims)
    rig.s1.cancel_finish = True
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert rig.s1.executions[eid]["cancel"]["state"] == "COMPLETED"
    assert rig.s1.inputs[rig.s0.activations[-1]]["task_id"] == other


def test_temporary_grant_in_fault_history_stays_fenced(rig, monkeypatch):
    eid = start_cancel(rig)
    finish = rig.s0.finish

    def with_temporary(inv, eid, card, terminal, unsettled):
        temporary = {"role": "arm", "resource_id": "LA", "access": "DRIVE"}
        rig.s0.claims["LA"] = [
            {"execution_id": eid, "access": "DRIVE", "generation": 1}
        ]
        return finish(
            {**inv, "bindings": [*inv["bindings"], temporary]},
            eid,
            card,
            terminal,
            unsettled,
        )

    monkeypatch.setattr(rig.s0, "finish", with_temporary)
    rig.s1.finish(eid, "FAILED", ("LA",))
    rig.until(lambda: rig.store.one("SELECT state FROM attempts")[0] == "CLOSED")
    assert rig.store.one(
        "SELECT 1 FROM resource_fences WHERE rid='LA' AND cause=?", (eid,)
    )
    assert not rig.recovery.settled(rig.task, 1)
    rig.s0.clear(eid, ["LA"])
    rig.until(lambda: rig.recovery.settled(rig.task, 1))


def test_overbroad_signed_clearance_is_inconclusive(rig):
    eid = start_cancel(rig)
    rig.s1.finish(eid, "FAILED", ("RH",))
    rig.until(lambda: rig.store.one("SELECT 1 FROM resource_fences WHERE rid='RH'"))
    rig.s0.clear(eid, ["RH", "E"])  # E was independently settled.
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='RH'")
    rig.s0.clear(eid, ["RH"])
    rig.until(lambda: rig.recovery.settled(rig.task, 1))


@pytest.mark.parametrize(
    "legacy_view", [False, True], ids=["restart", "legacy-current"]
)
def test_recovery_read_crash_preserves_outstanding_work(rig, monkeypatch, legacy_view):
    eid = start_cancel(rig)
    rig.s1.finish(eid, "FAILED", ("RH",))
    rig.until(lambda: rig.store.one("SELECT state FROM attempts")[0] == "CLOSED")
    rig.s0.clear(eid, ["RH"])
    rig.clock.advance(rig.settings.poll_ns)

    def crash(record):
        raise RuntimeError("lost process before fence decision")

    with monkeypatch.context() as local:
        local.setattr(rig.s0, "history", crash)
        with pytest.raises(RuntimeError, match="lost process"):
            rig.recovery.step()
    if legacy_view:
        # Reopen a database left between the two commits by the old driver.
        with rig.store.transaction() as tx:
            tx.db.execute("UPDATE attempts SET view='CURRENT' WHERE eid=?", (eid,))
    rig.restart()
    assert not rig.recovery.settled(rig.task, 1)
    rig.until(
        lambda: not rig.store.one("SELECT 1 FROM resource_fences WHERE cause=?", (eid,))
    )
    assert rig.recovery.settled(rig.task, 1)


@pytest.mark.parametrize(
    "change", ["body_id", "profile_revision", "target", "forbidden"]
)
def test_dispatch_binds_body_and_grounding(rig, change):
    if change == "body_id":
        rig.task = rig.api.submit_task(
            "operator", "wrong-body", rig.intent, body="different-body"
        ).task_id
    else:
        rig.start()

        def move_after_brief():
            if change == "profile_revision":
                rig.s0.profile["profile_revision"] = rig.s0.body_ref[
                    "profile_revision"
                ] = "next"
                from dataclasses import replace

                auth = rig.resolver.authority
                rig.resolver.authority = replace(
                    auth,
                    grants=auth.grants | {(b, "next", d) for b, _, d in auth.grants},
                )
            else:
                entity = rig.world.entities[
                    "cup.red" if change == "target" else "cup.blue"
                ]
                entity["grounding"]["bbox"]["value"][0] += 5

        rig.monitor.on_push = move_after_brief
    rig.driver.run_until_idle()
    assert not any(req.op == "createExecution" for req in rig.s1.calls)
    if change == "body_id":
        assert not rig.monitor.messages


def test_driver_loads_immutable_node_sequences(rig, monkeypatch):
    expected = rig.planner.graphs[1].nodes[0]
    original = rig.resolver.resolve
    loaded = []

    def observe(node, ctx, intent):
        loaded.append(node)
        return original(node, ctx, intent)

    monkeypatch.setattr(rig.resolver, "resolve", observe)
    rig.start()
    rig.until(lambda: rig.s0.activations)
    assert len(loaded) >= 2
    assert all(node == expected for node in loaded)
