import json

import pytest
from policy_harness.audit import trace
from policy_harness.model import stamp
from policy_harness.plan import FixedPlanner, PlanGraph

from ..scenario.loader import graph, load_case
from ..scenario.vectors import check


def fail_phase(
    rig,
    example,
    event_id,
    receipt_first=False,
    failure="GRACE_EXPIRED",
    *,
    state="DISPATCHED",
):
    a = rig.store.one(
        "SELECT a.*,b.payload FROM attempts a JOIN briefs b USING(inv) WHERE a.state=? ORDER BY a.number DESC LIMIT 1",
        (state,),
    )
    brief = json.loads(a["payload"])
    event = example("event.required-clause-unarmed-grace-expired")
    event["event_id"] = event_id
    event["protection_ref"] = "protect." + event_id.removeprefix("event.")
    event["scope"]["task_id"] = rig.task
    event["observed_at"] = stamp(rig.clock.now())
    context = event["detection"]["phase_contexts"][0]
    context.update(
        brief_id=brief["brief_id"],
        goal_revision=a["rev"],
        plan_node_id=a["node"],
        task_id=rig.task,
        attempt=a["number"],
        invocation_id=a["inv"],
        evaluated_protection_epoch=brief["expected_protection_epoch"],
    )
    event["detection"]["clause_failures"][0].update(
        brief_id=brief["brief_id"], failure=failure
    )
    receipt = rig.monitor.interrupt(
        rig.task, event, rig.s0, receipt_first=receipt_first
    )
    return event, receipt


def release(rig, event):
    rig.s0.protection_epoch += 1
    for rid in event["scope"]["resource_ids"]:
        rig.s0.protected.pop(rid, None)


def changed_observation(rig, row):
    obs = {
        "protocol_version": "1.0.0",
        "observation_id": "obs.changed",
        "captured_at": stamp(rig.clock.now()),
        "source": {"id": "sensor.independent", "boot_id": "camera.1"},
        "domain": "WORLD",
        "kind": "world/condition_change",
        "encoding": "condition@1",
        "upstream_refs": ["sensor.sample"],
        "evidence_refs": ["sensor.sample"],
        "payload_ref": "measurement.change",
    }
    msg = rig.monitor.publish(rig.task, obs)
    witness = {
        k: msg[k] for k in ("observation_id", "producer", "source", "captured_at")
    }
    rig.world.changes[obs["payload_ref"]] = {
        **witness,
        "task": rig.task,
        "revision": rig.api.query_task("operator", rig.task)["goal_revision"],
        "fingerprint": row["fp"],
        "before": "missing",
        "after": "measured",
    }
    rig.driver.run_until_idle()
    return msg


@pytest.mark.parametrize("receipt_first", [False, True])
def test_scn_f01b_retry_budget(rig, example, scenarios_dir, receipt_first):
    case = load_case(scenarios_dir, "A01")
    from dataclasses import replace

    first_plan = graph(case, rig.cards, "cup.red")
    acquire = replace(
        next(n for n in first_plan.nodes if n.id == "acquire"), depends=()
    )
    rig.planner = FixedPlanner({1: first_plan, 2: PlanGraph((acquire,), acquire.id)})
    rig.start()

    def acquire_count():
        return sum(
            rig.s1.inputs[i]["plan_node_id"] == "acquire" for i in rig.s0.activations
        )

    rig.until(lambda: acquire_count() == 1)
    rig.s1.auto_finish = False
    first, _ = fail_phase(rig, example, "event.first", receipt_first)
    rig.driver.run_until_idle()
    release(rig, first)
    rig.until(lambda: acquire_count() == 2)
    assert rig.store.one("SELECT used FROM retry_budgets")[0] == 1
    rig.restart()
    rig.until(
        lambda: (
            rig.store.one("SELECT 1 FROM attempts WHERE state='DISPATCHED'")
            and not rig.store.one("SELECT 1 FROM resume_checks")
        )
    )
    event, receipt = fail_phase(
        rig, example, "event.required-clause-unarmed-grace-expired", receipt_first
    )
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM rearm_failures WHERE event=? AND state='DENIED'",
            (event["event_id"],),
        )
    )
    release(rig, event)
    rig.clock.advance(20_000_000)
    rig.driver.run_until_idle()
    assert acquire_count() == 2
    slot = "contact_force_envelope"
    assert not rig.budgets.offer_change(
        event["event_id"], slot, event["evidence_refs"][0]
    )
    row = rig.store.one(
        "SELECT * FROM rearm_failures WHERE event=?", (event["event_id"],)
    )
    msg = changed_observation(rig, row)
    assert rig.budgets.offer_change(event["event_id"], slot, msg["observation_id"])
    assert not rig.budgets.offer_change(event["event_id"], slot, msg["observation_id"])
    rig.until(lambda: acquire_count() == 3)
    records = trace(rig.store, rig.task)
    records = [
        r
        for r in records
        if (r["data"].get("event", event["event_id"]) == event["event_id"])
    ]

    def translated(kind, key, value):
        return [(r["seq"], {key: value}) for r in records if r["kind"] == kind]

    projected = {
        "req": [(0, rig.monitor.protection_requests[-1])],
        "irq": [
            (r["seq"], r["data"])
            for r in records
            if r["kind"] == "interrupt" and r["data"]["event_id"] == event["event_id"]
        ],
        "applied": [
            (r["seq"], r["data"])
            for r in records
            if r["kind"] == "protection" and r["data"]["event_ref"] == event["event_id"]
        ],
        "spent": translated("budget_exhausted", "同条件", "已耗尽"),
        "deny": translated("dispatch_denied", "同条件新调用", "未派发"),
        "changed": translated("condition_changed", "工况", "变化已核实"),
        "replan": translated("replan_changed", "入口", "变化条件已对账"),
    }
    labels = check(case, "F01b", projected)
    assert (
        receipt["protection_id"] == event["protection_ref"]
        and labels["hold"] == "M1 不验证"
    )


def test_retry_budget_debit_rollback(rig, example):
    from ..fakes.faults import SimulatedCrash

    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: rig.s0.activations)
    event, _ = fail_phase(rig, example, "event.retry")
    rig.driver.run_until_idle()
    release(rig, event)

    def crash(point):
        if point == "after_budget_debit":
            raise SimulatedCrash

    rig.faults.cut = crash
    with pytest.raises(SimulatedCrash):
        rig.until(lambda: len(rig.s0.activations) > 1)
    assert not rig.store.one("SELECT 1 FROM retry_budgets")
    rig.restart()
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert rig.store.one("SELECT used FROM retry_budgets")[0] == 1


@pytest.mark.parametrize("failure", ["UNSUPPORTED", "REJECTED"])
def test_retry_budget_disallows_ineligible_failure(rig, example, failure):
    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: rig.s0.activations)
    event, _ = fail_phase(rig, example, "event.no-rearm", failure=failure)
    rig.driver.run_until_idle()
    release(rig, event)
    rig.clock.advance(20_000_000)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM rearm_failures")[0] == "DENIED"
    assert not rig.store.one("SELECT used FROM retry_budgets")
    assert len(rig.s0.activations) == 1


def test_duplicate_change_evidence_and_idempotent_budget_denial(rig, example):
    from dataclasses import replace

    from .test_ph_retry_groups import failures

    def zero_budget():
        budgets = rig.budgets
        budgets.policy = replace(budgets.policy, limits={"sim.rearm": 0})
        return budgets

    rig.planner.graphs.update({2: rig.planner.graphs[1], 3: rig.planner.graphs[1]})
    budgets = zero_budget()
    first = failures(rig, example, None)
    row = rig.store.one("SELECT * FROM rearm_failures")
    rig.clock.advance(rig.settings.poll_ns)
    msg = changed_observation(rig, row)
    assert budgets.offer_change(first["event_id"], row["slot"], msg["observation_id"])
    rig.until(lambda: len(rig.s0.activations) == 2)
    event, _ = fail_phase(rig, example, "event.second")
    rig.driver.run_until_idle()
    release(rig, event)
    rig.restart()
    budgets = zero_budget()
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert not budgets.offer_change(
        event["event_id"], row["slot"], msg["observation_id"]
    )
    audit = [
        e
        for e in trace(rig.store, rig.task)
        if e["data"].get("event") == event["event_id"]
    ]
    assert all(
        sum(e["kind"] == kind for e in audit) == 1
        for kind in ("dispatch_denied", "budget_exhausted")
    )
    assert any(
        e["kind"] == "change_evidence_denied"
        and e["data"]["reason"] == "duplicate_change_evidence"
        for e in audit
    )
    assert len(rig.s0.activations) == 2


@pytest.mark.parametrize("failure", ["UNSUPPORTED", "GRACE_EXPIRED"])
@pytest.mark.parametrize(
    "receipt_first", [False, True], ids=["event-first", "receipt-first"]
)
def test_failure_during_first_brief_owns_retry(rig, example, failure, receipt_first):
    rig.s1.auto_finish = False
    first = rig.start_frozen()

    def interrupt():
        rig.monitor.on_push = None
        event, _ = fail_phase(
            rig, example, "event.first-push", receipt_first, failure, state="FROZEN"
        )
        assert rig.inbox.step()
        release(rig, event)

    rig.monitor.on_push = interrupt
    rig.world.retry_allowed = True
    assert rig.dispatch.send()
    assert not rig.s0.activations
    # Keep the other half of the event/receipt pair offline through recovery.
    remaining = rig.monitor.pending.pop()
    rig.restart()
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert len(rig.store.rows("SELECT inv FROM attempts")) == 1
    rig.inbox.ingest(*remaining)
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    state = rig.store.one(
        "SELECT state FROM rearm_failures WHERE inv=?", (first["inv"],)
    )[0]
    if failure == "UNSUPPORTED":
        assert state == "DENIED" and not rig.s0.activations
        assert not rig.store.one("SELECT 1 FROM retry_budgets")
    else:
        assert state == "REARMED"
        assert rig.store.one("SELECT used FROM retry_budgets")[0] == 1
        assert len(rig.s0.activations) == 1
        assert rig.s1.inputs[rig.s0.activations[0]]["attempt"] == 2
