import json

import pytest
from policy_harness.budgets import (
    ChangedCondition,
    RetryBudgets,
    RetryRule,
    fingerprint,
)
from policy_harness.model import timestamp

from .test_ph_crash_matrix import SimulatedCrash, restart


def unarmed(r, example, *, first, receipt_first=False, failure="GRACE_EXPIRED"):
    row = r.store.db.execute(
        "SELECT * FROM attempts WHERE state='ADMITTED' ORDER BY rowid DESC LIMIT 1"
    ).fetchone()
    brief = json.loads(row["brief"])
    msg = example("event.required-clause-unarmed-grace-expired")
    if first:
        msg["event_id"] += ".prior"
        msg["protection_ref"] += ".prior"
    msg["scope"]["task_id"] = r.task
    ctx = msg["detection"]["phase_contexts"][0]
    ctx.update(
        task_id=r.task,
        plan_node_id=row["node"],
        attempt=row["number"],
        invocation_id=row["inv"],
        brief_id=brief["brief_id"],
    )
    slot = msg["detection"]["clause_failures"][0]
    slot.update(brief_id=brief["brief_id"], failure=failure)
    msg["observed_at"] = timestamp(r.clock)
    receipt = r.s0.protect(r.monitor.request_hold(msg))
    msg = r.monitor.publish(msg)
    if receipt_first:
        r.inbox.ingest_protection(r.task, r.s0.source["id"], receipt)
    r.inbox.ingest(r.task, "monitor.local", msg)
    if not receipt_first:
        r.inbox.ingest_protection(r.task, r.s0.source["id"], receipt)
    r.driver.run_until_idle()
    r.clock.advance(10_000_000)
    r.driver.run_until_idle()
    return msg, row


def budget(r, row, limit=1):
    slot = "generic/contact_force_envelope@1"
    digest = json.loads(row["invocation"])["capability_ref"]["schema_digest"]
    return RetryBudgets(
        r.inbox,
        {(digest, slot): RetryRule("rearm.sim.1", limit)},
        lambda event: r.changes.get(event),
        frozenset({"independent.camera"}),
    )


def setup_retry(a01, attach_inbox):
    r = a01
    attach_inbox(r)
    r.monitor.start_stream()
    r.inbox.subscribe("monitor.local", r.monitor.boot, 0)
    r.changes = {}
    while not r.store.db.execute(
        "SELECT 1 FROM attempts WHERE node='acquire' AND state='ADMITTED'"
    ).fetchone():
        assert r.driver.step()
    return r


def changed(r, event, row):
    fp = fingerprint(
        json.loads(row["invocation"]),
        json.loads(row["brief"]),
        event["detection"]["clause_failures"][0]["missing_stream_refs"],
    )
    return ChangedCondition(
        r.task,
        1,
        event["event_id"],
        "vision.proof",
        "independent.camera",
        "camera.1",
        1,
        r.clock.now(),
        fp,
        "validated.new-baseline",
    )


def exercise_f01b(r, example, attach_inbox, receipt_first):
    first, row = unarmed(r, example, first=True, receipt_first=receipt_first)
    budgets = budget(r, row)

    def fail(point):
        if point == "after_budget_debit":
            raise SimulatedCrash

    r.executor.crash = fail
    with pytest.raises(SimulatedCrash):
        budgets.consider(r.task, first["event_id"])
    assert r.store.db.execute("SELECT COUNT(*) FROM retry_budgets").fetchone()[0] == 0
    restart(r)
    attach_inbox(r, r.inputs)
    assert budget(r, row).consider(r.task, first["event_id"])
    assert r.driver.step()
    second, row = unarmed(r, example, first=False, receipt_first=receipt_first)
    restart(r)
    attach_inbox(r, r.inputs)
    budgets = budget(r, row)
    calls = r.provider.activations
    assert not budgets.consider(r.task, second["event_id"])
    assert r.store.task(r.task)["state"] == "REPLAN_REQUIRED"
    assert r.provider.activations == calls
    evidence = changed(r, second, row)
    from dataclasses import replace

    r.changes[second["event_id"]] = replace(evidence, producer="monitor.local")
    assert not budgets.consider(r.task, second["event_id"])
    r.changes[second["event_id"]] = evidence
    assert budgets.consider(r.task, second["event_id"])
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "SUCCESS"
    return second


def test_retry_budget_fingerprint_changes(rig):
    from .test_ph_reconcile import frozen

    row = frozen(rig)
    inv, brief = json.loads(row["invocation"]), json.loads(row["brief"])
    original = fingerprint(inv, brief, ["one"])
    assert fingerprint(inv, brief, ["two"]) != original
    assert fingerprint({**inv, "params": {}}, brief, ["one"]) != original


@pytest.mark.parametrize("failure", ["UNSUPPORTED", "REJECTED"])
def test_retry_budget_non_grace_failure(rig_factory, attach_inbox, example, failure):
    from policy_harness.plan import PlanGraph, PlanNode

    r = rig_factory(
        lambda _: {
            "primary": PlanGraph(
                (
                    PlanNode(
                        "acquire",
                        "tvla.acquire_object",
                        "sim/acquire@1",
                        {"target_id": "cup.red"},
                    ),
                ),
                "acquire",
                "sim/acquire@1",
            )
        }
    )
    setup_retry(r, attach_inbox)
    event, row = unarmed(r, example, first=True, failure=failure)
    assert not budget(r, row, 3).consider(r.task, event["event_id"])
    assert (
        r.provider.activations == 1
        and not r.store.db.execute("SELECT * FROM retry_budgets").fetchone()
    )


def test_duplicate_change_evidence_and_idempotent_budget_denial(
    rig_factory, attach_inbox, example
):
    from policy_harness.plan import PlanGraph, PlanNode

    r = rig_factory(
        lambda _: {
            "primary": PlanGraph(
                (
                    PlanNode(
                        "acquire",
                        "tvla.acquire_object",
                        "sim/acquire@1",
                        {"target_id": "cup.red"},
                    ),
                ),
                "acquire",
                "sim/acquire@1",
            )
        }
    )
    setup_retry(r, attach_inbox)
    first, row = unarmed(r, example, first=True)
    b = budget(r, row, limit=0)
    r.changes[first["event_id"]] = changed(r, first, row)
    assert b.consider(r.task, first["event_id"]) and r.driver.step()
    second, row = unarmed(r, example, first=False)
    identity = second["event_id"]
    assert not b.consider(r.task, identity)
    restart(r)
    attach_inbox(r, r.inputs)
    b = budget(r, row, limit=0)
    assert not b.consider(r.task, identity)
    logs = r.api.stream_task_events("user", r.task)
    for kind in ("budget_exhausted", "dispatch_denied"):
        assert (
            len(
                [
                    e
                    for e in logs
                    if e["kind"] == kind and e["data"].get("event_id") == identity
                ]
            )
            == 1
        )
    r.changes[identity] = changed(
        r, second, row
    )  # new failure, previously spent observation and producer sequence
    assert not b.consider(r.task, identity)
    denial = r.api.stream_task_events("user", r.task)[-1]
    assert (
        denial["kind"] == "change_evidence_denied"
        and denial["data"]["reason"] == "duplicate_change_evidence"
    )
    assert r.store.task(r.task)["state"] == "REPLAN_REQUIRED"
