"""Replay the same single-attempt transaction boundaries on a file-backed Core store."""

import json
import random
import sqlite3
from contextlib import closing
from copy import deepcopy

import pytest
from policy_harness.contracts.operations import Advice, ErrorPolicy
from policy_harness.s1.port import RawReply

STATUSES = (*range(100, 200), *range(300, 600))


def failure(status):
    return RawReply(
        status,
        "application/problem+json",
        json.dumps(
            {"reason_code": "x-sim/fault", "status": status, "detail": "canceled"}
        ).encode(),
    )


def facts(rig):
    return tuple(rig.store.one("SELECT admission,eid,latest FROM attempts")), [
        tuple(r)
        for r in rig.store.rows(
            "SELECT body,rid,cause_type,cause,task FROM resource_fences ORDER BY body,rid,cause_type,cause"
        )
    ]


def checkpoint(rig):
    db = sqlite3.connect(":memory:")
    rig.store.db.backup(db)
    fields = (
        (rig.s1, ("ledger", "executions", "inputs", "create_keys", "cancel_keys")),
        (
            rig.s0,
            (
                "generation",
                "claims",
                "records",
                "tokens",
                "activations",
                "clearances",
                "protected",
            ),
        ),
    )
    states = [
        (owner, k, deepcopy(getattr(owner, k))) for owner, keys in fields for k in keys
    ]

    def restore():
        db.backup(rig.store.db)
        for owner, k, value in states:
            setattr(owner, k, deepcopy(value))
        rig.s1.faults.clear()
        rig.s1.calls.clear()
        rig.monitor.messages.clear()

    return db, restore


@pytest.mark.parametrize(
    "op", ["createExecution", "lookupInvocation", "getExecution", "cancelExecution"]
)
def test_transport_invariance_exhaustive(rig, op):
    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts"))
    if op == "lookupInvocation":
        rig.s1.faults["createExecution"].append(("after", failure(500)))
        rig.dispatch.send()
    elif op in ("getExecution", "cancelExecution"):
        rig.dispatch.send()
        if op == "cancelExecution":
            rig.api.cancel_task("operator", rig.task, "stop")
            assert rig.store.one("SELECT state FROM cancel_intents")[0] == "READY"
    step = {
        "createExecution": rig.dispatch.send,
        "lookupInvocation": rig.reconcile.step,
        "getExecution": lambda: rig.lanes.run("core.poll"),
        "cancelExecution": lambda: rig.lanes.run("core.send_cancel"),
    }[op]
    initial = facts(rig)
    db, restore = checkpoint(rig)
    with closing(db):
        for policy in (
            ErrorPolicy(),
            ErrorPolicy({(op, s): Advice(True, True) for s in STATUSES}),
        ):
            rig.client.policy = policy
            for position in ("before", "after"):
                for status in STATUSES:
                    restore()
                    rig.s1.faults[op].append((position, failure(status)))
                    assert step() and not rig.s1.faults[op], (op, status)
                    assert facts(rig) == initial
                    expected = int(op != "createExecution" or position == "after")
                    assert len(rig.s0.activations) == expected
                # Release legal reads after the all-failure prefix.
                rig.clock.advance(rig.settings.poll_ns)
                rig.driver.run_until_idle()
                assert len(rig.s0.activations) == expected
                if expected:
                    assert (
                        rig.store.one("SELECT admission FROM attempts")[0] == "ADMITTED"
                    )
                else:
                    assert rig.store.one("SELECT view FROM attempts")[0] == "UNKNOWN"


def workflow_outcome(rig, quarantined):
    a = rig.store.one("SELECT * FROM attempts")
    core = rig.store.execution(a)
    physical = rig.s1.executions.get(a["eid"])
    return (
        tuple(a[key] for key in ("admission", "eid", "state")),
        rig.api.query_task("operator", rig.task)["state"],
        rig.store.one("SELECT state FROM nodes")[0],
        (core["state"], core["cancel"]) if core else None,
        (physical["state"], deepcopy(physical.get("result"))) if physical else None,
        rig.store.one("SELECT payload FROM outbox")[0],
        len(rig.s0.activations),
        quarantined,
        facts(rig)[1],
        [
            tuple(r)
            for r in rig.store.rows("SELECT inv,frozen FROM outbox ORDER BY inv")
        ],
        [
            tuple(r)
            for r in rig.store.rows(
                "SELECT * FROM node_fences ORDER BY task,rev,node,event"
            )
        ],
    )


def compare_workflows(baseline, actual, seed):
    assert actual == baseline, f"status-invariance mismatch seed={seed}"


@pytest.mark.parametrize(
    "suppress", [False, True], ids=["empty-policy", "suppress-all"]
)
def test_transport_invariance_200_seeds(rig, monkeypatch, suppress):
    from policy_harness.runtime import ManualClock

    from ..fakes.faults import SimulatedCrash

    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.start_frozen()
    initial = rig.clock.now()
    rig.reconcile.absence.excludes_prior = lambda *_: True
    db, restore = checkpoint(rig)
    policy = (
        ErrorPolicy(
            {(op, s): Advice(True, True) for op in rig.ops.specs for s in STATUSES}
        )
        if suppress
        else ErrorPolicy()
    )

    def replay(outcome, rng=None):
        restore()
        clock = ManualClock(initial)
        monkeypatch.setattr(rig.clock, "now", clock.now)
        rig.client.policy = policy if rng else ErrorPolicy()

        def delay(op, position):
            rig.s1.faults[op].append((position, failure(rng.choice(STATUSES))))

        if rng:
            delay("createExecution", "before" if outcome == "absent" else "after")
            for op in ("lookupInvocation", "getExecution", "cancelExecution"):
                for _ in range(rng.randint(1, 3)):
                    delay(
                        op,
                        "after"
                        if op == "cancelExecution"
                        else rng.choice(("before", "after")),
                    )
        if outcome == "absent" and not rng:

            def cut(point):
                if point == "after_send_intent":
                    raise SimulatedCrash

            with monkeypatch.context() as crashed:
                crashed.setattr(rig.faults, "cut", cut)
                with pytest.raises(SimulatedCrash):
                    rig.dispatch.send()
        else:
            rig.dispatch.send()
        if rng:
            failed_lookups = len(rig.s1.faults["lookupInvocation"])
            rig.driver.run_until_idle()
            assert len(rig.s1.faults["lookupInvocation"]) < failed_lookups
            assert tuple(
                rig.store.one("SELECT admission,eid,latest FROM attempts")
            ) == (None, None, None)
        for _ in range(8):
            rig.driver.run_until_idle()
            clock.advance(rig.settings.poll_ns)
        if outcome == "absent":
            clock.advance(2_000_000_000)
            rig.driver.run_until_idle()
            assert rig.store.one("SELECT state FROM attempts")[0] == "ABSENT"
            assert rig.store.one("SELECT state FROM nodes")[0] == "REOBSERVE"
            assert not rig.s0.activations
            assert rig.api.query_task("operator", rig.task)["state"] == "ACTIVE"
            return workflow_outcome(rig, [])

        assert len(rig.s0.activations) == 1
        assert rig.store.one(
            "SELECT 1 FROM attempts WHERE admission='ADMITTED' AND latest IS NOT NULL"
        )
        rig.api.cancel_task("operator", rig.task, "stop")
        for _ in range(6):
            rig.driver.run_until_idle()
            clock.advance(rig.settings.poll_ns)
        a = rig.store.one("SELECT * FROM attempts")
        assert rig.store.one("SELECT state FROM cancel_intents")[0] == "REGISTERED"
        assert rig.store.execution(a)["cancel"]["state"] == "ACCEPTED"
        if outcome == "stop-fault":
            rig.s1.finish(a["eid"], "FAILED", ("RH",))
        else:
            rig.s1.cancel_finish = True
        rig.driver.run_until_idle()
        rig.s1.cancel_finish = False
        quarantined = facts(rig)[1]
        if outcome == "stop-fault":
            assert [f[1] for f in quarantined] == ["RH"]
            assert (
                rig.api.query_task("operator", rig.task)["state"] == "CANCEL_REQUESTED"
            )
            rig.s0.clear(a["eid"], ["RH"])
            clock.advance(rig.settings.poll_ns)
            rig.driver.run_until_idle()
        terminal = rig.store.execution(rig.store.one("SELECT * FROM attempts"))
        physical = rig.s1.executions[a["eid"]]
        expected = (
            ("FAILED", "ACCEPTED")
            if outcome == "stop-fault"
            else ("CANCELED", "COMPLETED")
        )
        assert (terminal["state"], terminal["cancel"]["state"]) == expected
        assert (physical["state"], physical["cancel"]["state"]) == expected
        result = physical["result"]
        assert terminal["result"] == result
        assert (
            result["execution_id"],
            result["terminal_state"],
            result["reason_code"],
        ) == (a["eid"], expected[0], "x-sim/finished")
        assert {
            r["resource_id"]
            for r in result["resource_dispositions"]
            if r["disposition"] == "QUARANTINED"
        } == ({"RH"} if outcome == "stop-fault" else set())
        assert not facts(rig)[1]
        assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"
        assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
        return workflow_outcome(rig, quarantined)

    with closing(db):
        outcomes = ("absent", "canceled", "stop-fault")
        baselines = {outcome: replay(outcome) for outcome in outcomes}
        graceful_seeds = set()
        for seed in range(200):
            for outcome in ("canceled", ("absent", "stop-fault")[seed % 2]):
                compare_workflows(
                    baselines[outcome], replay(outcome, random.Random(seed)), seed
                )
                if outcome == "canceled":
                    graceful_seeds.add(seed)
        assert graceful_seeds == set(range(200)), (
            "each seed must exercise graceful cancellation"
        )


@pytest.mark.parametrize("changed_field", ["state", "result"])
def test_seeded_oracle_detects_provider_only_divergence(rig, changed_field):
    rig.start()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    baseline = workflow_outcome(rig, [])
    physical = next(iter(rig.s1.executions.values()))
    if changed_field == "result":
        physical["result"]["reason_code"] = "execution/diverged"
    else:
        physical["state"] = "DIVERGED"
    with pytest.raises(AssertionError, match="status-invariance mismatch seed=7"):
        compare_workflows(baseline, workflow_outcome(rig, []), 7)
