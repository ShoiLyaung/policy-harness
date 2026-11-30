from copy import deepcopy
from dataclasses import replace

import pytest
from policy_harness.canonical import jcs_bytes
from policy_harness.plan import FixedPlanner, PlanGraph
from policy_harness.s1.port import RawReply


def running(rig):
    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE latest IS NOT NULL"))
    return rig.store.one("SELECT * FROM attempts")


def test_operator_stop_sends_first_post_while_quarantined(rig):
    a = running(rig)
    conflict = rig.store.execution(a)
    conflict["progress"] = {
        "phase": "conflicting",
        "observed_at": conflict["updated_at"],
    }
    wrong = RawReply(200, "application/json", jcs_bytes(conflict))
    rig.s1.faults["getExecution"].extend([("before", wrong)] * 4)
    rig.clock.advance(rig.driver.poll_ns)
    assert (
        rig.driver.poll()
        and rig.store.one("SELECT view FROM attempts")[0] == "QUARANTINED"
    )
    rig.api.cancel_task("operator", rig.task, "stop")
    assert (
        rig.store.one("SELECT state FROM cancel_intents WHERE inv=?", (a["inv"],))[0]
        == "READY"
    )
    rig.driver.run_until_idle()
    intents = rig.store.rows("SELECT key,payload FROM cancel_intents")
    posts = [r for r in rig.s1.calls if r.op == "cancelExecution"]
    assert len(posts) == len(intents) == 1
    assert (posts[0].headers["idempotency-key"], posts[0].body) == tuple(intents[0])
    assert rig.s1.executions[a["eid"]]["state"] == "STOPPING"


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
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.poll()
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
    rig.clock.advance(rig.driver.poll_ns)
    assert rig.driver.poll()
    assert (
        rig.store.one("SELECT state FROM attempts WHERE eid=?", (eid,))[0] == "VERIFY"
    )
    rig.driver.graph()
    assert not rig.store.one("SELECT inv FROM attempts WHERE task=?", (other,))
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert (
        rig.store.one("SELECT state FROM attempts WHERE eid=?", (eid,))[0] == "CLOSED"
    )


@pytest.mark.parametrize(
    "quality", ["false", "unknown", "stale", "invalid", "missing_provenance"]
)
def test_contact_sample_must_qualify_when_present(rig, monkeypatch, quality):
    context = rig.world.context
    signal = rig.world.fact(
        {"false": "FALSE", "unknown": "UNKNOWN"}.get(quality, "TRUE")
    )
    if quality == "stale":
        rig.clock.advance(300_000_000)
    if quality == "invalid":
        signal = replace(signal, valid=False)
    if quality == "missing_provenance":
        signal = replace(signal, source="")

    def sample(*args):
        ctx = context(*args)
        ctx.proofs["generic/contact_evidence_available@2"] = signal
        return ctx

    monkeypatch.setattr(rig.world, "context", sample)
    rig.start()
    rig.driver.run_until_idle()
    assert not rig.s0.activations and not rig.monitor.messages


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("predicate", None),
        ("predicate", "unregistered syntax"),
        ("forbidden_targets", None),
        ("forbidden_targets", "cup.blue"),
        ("forbidden_targets", ["invalid id"]),
        ("target_id", {}),
    ],
)
def test_invalid_intent_is_never_accepted(rig, field, value):
    intent = dict(rig.intent)
    if value is None:
        del intent[field]
    else:
        intent[field] = value
    count = rig.store.one("SELECT count(*) FROM id_allocations")[0]
    with pytest.raises(ValueError):
        rig.api.submit_task(
            "operator", "invalid", intent, body=rig.s0.body_ref["body_id"]
        )
    assert rig.store.one("SELECT count(*) FROM id_allocations")[0] == count
    assert not rig.store.one("SELECT 1 FROM tasks")


def test_failed_node_does_not_measure_terminal_goal(rig, monkeypatch):
    rig.intent["predicate"] = "sim/task_goal@1"
    rig.start()
    rig.world.effect = lambda inv: setattr(rig.world, "held", "cup.blue")
    measure = rig.world.measure

    def eligible_measure(task, rev, predicate, params):
        assert predicate != "sim/task_goal@1", (
            "goal measurement before successful node evidence"
        )
        return measure(task, rev, predicate, params)

    monkeypatch.setattr(rig.world, "measure", eligible_measure)
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "FAILED")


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
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT 1 FROM resume_checks")
    assert len(rig.monitor.messages) == prior
    monkeypatch.setattr(rig.s0, "snapshot", snapshot)
    rig.until(lambda: len(rig.monitor.messages) > prior)
    assert not rig.store.one("SELECT 1 FROM resume_checks")


def test_brief_sink_oserror_leaves_attempt_unsent(rig):
    rig.start()

    def offline():
        raise OSError("brief sink offline")

    rig.monitor.on_push = offline
    for _ in range(3):
        with pytest.raises(OSError, match="brief sink offline"):
            rig.driver.run_until_idle()
        assert rig.store.one("SELECT state FROM attempts")[0] == "FROZEN"
        rig.clock.advance(rig.briefs.period)
    assert not any(r.op == "createExecution" for r in rig.s1.calls)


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
    assert rig.executor.send()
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
        rig.clock.advance(rig.driver.poll_ns)
        rig.driver.step()
    assert rig.s1.executions[a["eid"]]["cancel"]["state"] == "ACCEPTED"
    assert sum(r.op == "cancelExecution" for r in rig.s1.calls) == 1
