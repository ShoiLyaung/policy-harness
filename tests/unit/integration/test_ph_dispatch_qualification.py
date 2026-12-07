from copy import deepcopy
from dataclasses import replace

import pytest
from policy_harness.plan import FixedPlanner, PlanGraph
from policy_harness.s1.port import RawReply

from ..fakes.modules.reconcile import running


def test_get_observed_cancel_holds_scope_through_terminal_accounting(rig):
    a = running(rig)
    eid = a["eid"]
    # Another authenticated client won cancel. This Core's local outbox remains eligible.
    rig.client.cancel(
        eid,
        {
            "protocol_version": "1.0.0",
            "execution_id": eid,
            "idempotency_key": "external",
        },
        key="external",
    )
    rig.clock.advance(rig.settings.poll_ns)
    rig.lanes.run("core.poll")
    assert (
        rig.store.execution(rig.store.one("SELECT * FROM attempts"))["cancel"]["state"]
        == "ACCEPTED"
    )
    claims = deepcopy(rig.s0.claims)
    rig.s0.claims.clear()
    other = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.driver.run_until_idle()
    assert len(rig.s0.activations) == 1
    rig.s0.claims.update(claims)
    rig.s1.cancel_finish = True
    rig.clock.advance(rig.settings.poll_ns)
    assert rig.lanes.run("core.poll")
    assert (
        rig.store.one("SELECT state FROM attempts WHERE eid=?", (eid,))[0] == "VERIFY"
    )
    rig.lanes.run("core.graph")
    assert not rig.store.one("SELECT inv FROM attempts WHERE task=?", (other,))
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert (
        rig.store.one("SELECT state FROM attempts WHERE eid=?", (eid,))[0] == "CLOSED"
    )


def start_pair(rig, monkeypatch, workspace):
    pick = rig.planner.graphs[1].nodes[0]
    nodes = (replace(pick, id="right"), replace(pick, id="left"))
    rig.planner = FixedPlanner({1: PlanGraph(nodes, "left")})
    rig.s1.auto_finish = False
    context = rig.world.context

    def qualify(*args):
        ctx = context(*args)
        ctx.proofs["generic/workspaces_clear@1"] = rig.world.fact(workspace[0])
        ctx.proofs["generic/support_stable@1"] = rig.world.fact("TRUE")
        return ctx

    monkeypatch.setattr(rig.world, "context", qualify)
    rig.start()
    rig.until(lambda: len(rig.s0.activations) == 1)
    rig.world.roles.update(arm="LA", hand="LH")


@pytest.mark.parametrize("gate", ["condition", "unlisted", "axis_overlap"])
def test_simultaneous_picks_require_compatible_body_combination(rig, monkeypatch, gate):
    workspace = ["FALSE" if gate == "condition" else "TRUE"]
    start_pair(rig, monkeypatch, workspace)
    profile = rig.s0.profile
    combinations = profile["compatible_combinations"]
    left = next(r for r in profile["resources"] if r["resource_id"] == "LA")
    axes = left["axes"]
    if gate == "unlisted":
        profile["compatible_combinations"] = []
    if gate == "axis_overlap":
        left["axes"] = next(
            r["axes"] for r in profile["resources"] if r["resource_id"] == "RA"
        )
    rig.driver.run_until_idle()
    assert len(rig.s0.activations) == 1 and not rig.store.one(
        "SELECT 1 FROM attempts WHERE node='left'"
    )
    profile["compatible_combinations"] = combinations
    left["axes"] = axes
    workspace[0] = "TRUE"
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert rig.s1.executions[next(iter(rig.s1.executions))]["state"] == "RUNNING"


@pytest.mark.parametrize(
    "inconsistency",
    ["duplicate", "competing_writers", "foreign_owner", "foreign_grant"],
)
def test_live_brief_waits_for_unique_resource_evidence(rig, monkeypatch, inconsistency):
    running(rig)
    rig.restart()
    snapshot = rig.s0.snapshot

    def ambiguous():
        value = snapshot()
        row = next(r for r in value["resources"] if r["resource_id"] == "RH")
        if inconsistency == "duplicate":
            value["resources"].append({**row, "active_claims": [], "stable": "TRUE"})
        elif inconsistency == "competing_writers":
            row["active_claims"].append(
                {"execution_id": "another", "access": "DRIVE", "generation": 99}
            )
        else:
            row["owner"] = "another"
            if inconsistency == "foreign_grant":
                row["active_claims"][0]["execution_id"] = "another"

        return value

    monkeypatch.setattr(rig.s0, "snapshot", ambiguous)
    prior = len(rig.monitor.messages)
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT 1 FROM resume_checks")
    assert len(rig.monitor.messages) == prior
    monkeypatch.setattr(rig.s0, "snapshot", snapshot)
    rig.until(lambda: len(rig.monitor.messages) > prior)
    assert not rig.store.one("SELECT 1 FROM resume_checks")


def test_send_rechecks_parallel_condition_after_brief(rig, monkeypatch):
    workspace = ["TRUE"]
    start_pair(rig, monkeypatch, workspace)
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM attempts WHERE node='left' AND state='FROZEN'"
        )
    )

    def changed():
        workspace[0] = "FALSE"

    rig.monitor.on_push = changed
    assert rig.dispatch.send()
    assert len(rig.s0.activations) == 1
    assert rig.store.one("SELECT state FROM attempts WHERE node='left'")[0] == "BLOCKED"


def test_first_stop_precedes_due_reconciliation_reads(rig):
    a = running(rig)
    rig.restart()
    rig.s1.faults["lookupInvocation"].extend(
        [("before", RawReply(503, "application/json", b"{}"))] * 8
    )
    rig.api.cancel_task("operator", a["task"], "stop")
    for _ in range(4):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.step()
    assert rig.s1.executions[a["eid"]]["cancel"]["state"] == "ACCEPTED"
    assert sum(r.op == "cancelExecution" for r in rig.s1.calls) == 1
