"""Metamorphic tests over the real SQLite projections and in-process transport boundary."""

import json
import random

import pytest
from policy_harness.contracts.operations import Advice, ErrorPolicy

from .test_ph_reconcile import frozen


def state(r):
    return tuple(
        r.store.db.execute("SELECT state,execution,latest FROM attempts").fetchone()
    )


def test_transport_invariance_exhaustive(rig):
    r = rig
    a = frozen(r)
    r.provider.auto_finish = False
    ops = ("createExecution", "lookupInvocation", "getExecution", "cancelExecution")
    statuses = (*range(100, 200), *range(300, 600))
    eid = "exec." + a["inv"]
    db = r.store.db
    for suppress in (False, True):
        r.client.policy = ErrorPolicy(
            {(op, s): Advice(True, True) for op in ops for s in statuses}
            if suppress
            else {}
        )
        for op in ops:
            for when in ("before", "after"):
                for status in statuses:
                    with r.store.transaction():
                        db.execute("DELETE FROM read_schedule")
                        db.execute("DELETE FROM cancel_intents")
                        start = {
                            "createExecution": "FROZEN",
                            "lookupInvocation": "UNKNOWN",
                        }.get(op, "ADMITTED")
                        handle = eid if start == "ADMITTED" else None
                        db.execute(
                            "UPDATE attempts SET state=?,execution=?,latest=NULL",
                            (start, handle),
                        )
                        if op == "cancelExecution":
                            r.store.enqueue_cancel(a["inv"], "request")
                    row = db.execute("SELECT * FROM attempts").fetchone()
                    r.provider.inject(op, when, status)
                    if op == "createExecution":
                        r.provider.admissions.clear()
                        r.provider.executions.clear()
                        r.provider.payloads.clear()
                        r.provider.create_keys.clear()
                        r.s0.claims.clear()
                        r.provider.activations = 0
                        r.executor.send(row)
                        assert r.provider.activations == int(when == "after")
                    elif op == "lookupInvocation":
                        r.executor.reconciler.lookup(row)
                    elif op == "getExecution":
                        r.executor.read(row)
                    else:
                        r.executor.reconciler.cancel_step()
                    assert not r.provider.faults
                    assert state(r) == (
                        "UNKNOWN" if start == "FROZEN" else start,
                        handle,
                        None,
                    ), (op, when, status, suppress)
    with r.store.transaction():
        db.execute("DELETE FROM read_schedule")
        db.execute("DELETE FROM cancel_intents")
        db.execute("UPDATE attempts SET state='UNKNOWN',execution=NULL,latest=NULL")
    assert state(r) == ("UNKNOWN", None, None)
    r.driver.step()
    assert state(r)[:2] == ("ADMITTED", eid)
    r.driver.step()
    assert (
        json.loads(state(r)[2])["cancel"]["state"] == "ACCEPTED"
        and r.provider.activations == 1
    )


def test_transport_invariance_seeded_workflows(rig, monkeypatch):
    from copy import deepcopy
    from dataclasses import replace

    r = rig
    graph = r.planner.plans["primary"]
    r.planner.plans["primary"] = replace(
        graph, nodes=(replace(graph.nodes[0], capability="sim.move_unloaded"),)
    )
    frozen(r)
    r.executor.authority = {r.s0.source["id"]: r.s0.signer.public_key()}
    fenced_seeds = set()
    initial = r.clock.now()
    r.executor.reconciler.prior_grants = lambda inv, view: (
        inv["invocation_id"] not in r.s0.prior_grants
    )

    # Restore the exact frozen outbox and external ledger for every comparison.
    def replay(faults, after, policy, stop_fault):
        now = initial
        monkeypatch.setattr(r.clock, "now", lambda: now)
        r.provider.auto_finish = False
        r.provider.stop_fault = stop_fault
        r.s0.tokens.clear()
        r.s0.clearances.clear()
        r.s0.records.clear()
        r.s0.prior_grants.clear()
        quarantined = ()
        r.client.policy = policy
        r.provider.admissions.clear()
        r.provider.create_keys.clear()
        r.provider.cancel_keys.clear()
        r.provider.payloads.clear()
        r.provider.executions.clear()
        r.s0.claims.clear()
        r.s0.generation = 0
        r.provider.activations = 0
        db = r.store.db
        with r.store.transaction():
            for table in (
                "read_schedule",
                "pending_execution_reads",
                "admission_reads",
                "body_snapshots",
                "control_outbox",
                "brief_controls",
                "task_fences",
                "resource_fences",
                "execution_revisions",
                "cancel_intents",
            ):
                db.execute("DELETE FROM " + table)
            db.execute("UPDATE attempts SET state='FROZEN',execution=NULL,latest=NULL")
            db.execute("DELETE FROM client_requests WHERE operation='cancel'")
            db.execute("UPDATE briefs SET closed=0")
            db.execute("UPDATE nodes SET state='ACTIVE'")
            db.execute("UPDATE tasks SET state='ACTIVE'")
        if faults:
            r.provider.inject(
                "createExecution", "after" if after else "before", faults[0]
            )
        if after or faults:
            r.driver.step()
        if faults:
            assert state(r) == ("UNKNOWN", None, None)
        for code in faults[1:]:
            r.provider.inject("lookupInvocation", "before", code)
            r.executor.reconciler.lookup(
                db.execute("SELECT * FROM attempts").fetchone()
            )
            assert state(r) == ("UNKNOWN", None, None)
        r.executor.reconciler.lookup(db.execute("SELECT * FROM attempts").fetchone())
        if after:
            row = db.execute("SELECT * FROM attempts").fetchone()
            if faults:
                r.provider.inject("getExecution", "after", faults[-1])
                r.executor.read(row)
                assert state(r)[2] is None
            r.executor.read(row)
            r.api.cancel_task(
                "user",
                r.task,
                "cancel."
                + str(db.execute("SELECT COUNT(*) FROM task_events").fetchone()[0]),
            )
            if faults:
                r.provider.inject("cancelExecution", "after", faults[0])
            r.executor.reconciler.cancel_step()
            with r.store.transaction():
                db.execute("UPDATE cancel_intents SET due=0")
            r.executor.reconciler.cancel_step()
            r.provider.auto_finish = True
            now = replace(now, t=now.t + 20_000_000)
            r.driver.run_until_idle()
            quarantined = tuple(
                map(
                    tuple,
                    db.execute(
                        "SELECT * FROM resource_fences ORDER BY body,resource,cause"
                    ),
                )
            )
            if stop_fault:
                assert quarantined and state(r)[0] == "CANCEL_FENCED"
                r.s0.clear(row["execution"], [f[1] for f in quarantined])
                now = replace(now, t=now.t + 20_000_000)
                r.driver.run_until_idle()
        else:
            now = replace(now, t=now.t + 1_000_000_000)
            r.executor.reconciler.lookup(
                db.execute("SELECT * FROM attempts").fetchone()
            )
            r.driver.reobserve(r.task)
        task_state = r.store.task(r.task)["state"]
        attempt_state, eid, latest = state(r)
        assert (task_state, attempt_state) == (
            ("CANCEL_SETTLED", "RECONCILED") if after else ("SUCCESS", "ABSENCE_PROVEN")
        )
        fences = tuple(
            tuple(map(tuple, db.execute("SELECT * FROM " + table + " ORDER BY rowid")))
            for table in ("task_fences", "resource_fences", "baseline_holds")
        )

        return (
            json.loads(
                db.execute(
                    "SELECT payload FROM admission_reads ORDER BY seq DESC LIMIT 1"
                ).fetchone()[0]
            )["status"],
            eid,
            json.loads(latest)["cancel"] if latest else None,
            r.provider.activations,
            task_state,
            attempt_state,
            fences,
            (
                r.provider.executions[eid]["state"],
                deepcopy(r.provider.executions[eid]["result"]),
            )
            if eid
            else None,
            quarantined,
        )

    for seed in range(200):
        rng = random.Random(seed)
        after = rng.choice([True, False])
        codes = rng.choices(
            [301, 401, 403, 404, 409, 429, 500, 502, 503, 599], k=rng.randint(2, 6)
        )
        rules = {
            (op, c): Advice(True, True)
            for op in (
                "createExecution",
                "lookupInvocation",
                "getExecution",
                "cancelExecution",
            )
            for c in codes
        }
        stop_fault = after and seed % 3 == 0
        baseline = replay([], after, ErrorPolicy(), stop_fault)
        if baseline[-1]:
            fenced_seeds.add(seed)
        assert replay(codes, after, ErrorPolicy(), stop_fault) == baseline, (
            f"status-invariance mismatch seed={seed}"
        )
        assert replay(codes, after, ErrorPolicy(rules), stop_fault) == baseline, (
            f"status-invariance mismatch seed={seed}"
        )

    assert fenced_seeds, "seeded oracle never compared an actual resource fence"


@pytest.mark.parametrize("changed_field", ["state", "result"])
def test_seeded_oracle_detects_provider_only_divergence(
    rig, monkeypatch, changed_field
):
    """Inject a provider-only discrepancy after Core has finished its reads."""
    r = rig
    task = r.store.task
    corruptions = []

    def corrupt_at_comparison(task_id):
        snapshot = task(task_id)
        if snapshot["state"] == "CANCEL_SETTLED" and any(
            r.client.policy.classify("cancelExecution", s).alert
            for s in (301, 401, 403, 404, 409, 429, 500, 502, 503, 599)
        ):
            for doc in r.provider.executions.values():
                if changed_field == "result":
                    doc["result"]["reason_code"] = "execution/diverged"
                else:
                    doc["state"] = "DIVERGED"
                corruptions.append(changed_field)
        return snapshot

    monkeypatch.setattr(r.store, "task", corrupt_at_comparison)
    with pytest.raises(AssertionError, match="status-invariance mismatch seed="):
        test_transport_invariance_seeded_workflows(r, monkeypatch)
    assert corruptions
