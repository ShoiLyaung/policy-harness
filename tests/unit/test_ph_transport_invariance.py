"""Replay the same single-attempt transaction boundaries on a file-backed Core store."""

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
        b'{"reason_code":"ledger/rejected","detail":"canceled"}',
    )


def facts(rig):
    return tuple(rig.store.one("SELECT admission,eid,latest FROM attempts")), [
        tuple(r)
        for r in rig.store.rows(
            "SELECT body,rid,cause FROM resource_fences ORDER BY body,rid,cause"
        )
    ]


def checkpoint(rig):
    db = sqlite3.connect(":memory:")
    rig.store.db.backup(db)
    fields = (
        (rig.s1, ("ledger", "executions", "inputs", "create_keys", "cancel_keys")),
        (rig.s0, ("generation", "claims", "records", "tokens", "activations")),
    )
    states = [
        (owner, k, deepcopy(getattr(owner, k))) for owner, keys in fields for k in keys
    ]

    def restore():
        db.backup(rig.store.db)
        for owner, k, value in states:
            setattr(owner, k, deepcopy(value))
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
        rig.executor.send()
    elif op in ("getExecution", "cancelExecution"):
        rig.executor.send()
        if op == "cancelExecution":
            rig.api.cancel_task("operator", rig.task, "stop")
            assert rig.store.one("SELECT state FROM cancel_intents")[0] == "READY"
    step = {
        "createExecution": rig.executor.send,
        "lookupInvocation": rig.driver.reconciler.step,
        "getExecution": rig.driver.poll,
        "cancelExecution": rig.driver.reconciler.cancel,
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
                rig.clock.advance(rig.driver.poll_ns)
                rig.driver.run_until_idle()
                assert len(rig.s0.activations) == expected
                if expected:
                    assert (
                        rig.store.one("SELECT admission FROM attempts")[0] == "ADMITTED"
                    )
                else:
                    assert rig.store.one("SELECT view FROM attempts")[0] == "UNKNOWN"


@pytest.mark.parametrize(
    "suppress", [False, True], ids=["empty-policy", "suppress-all"]
)
def test_transport_invariance_200_seeds(rig, suppress):
    task = rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts"))
    db, restore = checkpoint(rig)
    rig.driver.run_until_idle()
    rig.api.cancel_task("operator", task, "stop")
    rig.until(
        lambda: (
            rig.store.execution(rig.store.one("SELECT * FROM attempts"))["state"]
            == "CANCELED"
        )
    )

    def normalized():
        a = rig.store.one("SELECT * FROM attempts")
        e = rig.store.execution(a)
        return (
            a["admission"],
            a["eid"],
            e["state"],
            e["cancel"]["state"],
            facts(rig)[1],
            len(rig.s0.activations),
        )

    baseline = normalized()
    with closing(db):
        for seed in range(200):
            restore()
            rng = random.Random(seed)
            # Restore the same issue window for each frozen input.
            from policy_harness.runtime import ManualClock, Stamp

            fresh = ManualClock(Stamp(0, "sim"))
            for owner in (
                rig,
                rig.s0,
                rig.s1,
                rig.world,
                rig.executor,
                rig.resolver,
                rig.briefs,
                rig.driver,
                rig.driver.verifier,
                rig.driver.reconciler,
                rig.driver.reconciler.absence,
            ):
                owner.clock = fresh
            rig.client.policy = (
                ErrorPolicy(
                    {
                        (op, s): Advice(True, True)
                        for op in rig.ops.specs
                        for s in STATUSES
                    }
                )
                if suppress
                else ErrorPolicy()
            )
            rig.s1.faults["createExecution"].append(
                ("after", failure(rng.choice(STATUSES)))
            )
            for op in ("lookupInvocation", "getExecution", "cancelExecution"):
                for _ in range(rng.randint(1, 3)):
                    position = (
                        "after"
                        if op == "cancelExecution"
                        else rng.choice(("after", "before"))
                    )
                    rig.s1.faults[op].append((position, failure(rng.choice(STATUSES))))
            rig.driver.run_until_idle()
            assert rig.store.one("SELECT admission FROM attempts")[0] is None, seed
            rig.until(
                lambda: rig.store.one("SELECT latest FROM attempts")[0] is not None
            )
            rig.api.cancel_task("operator", task, "stop")
            rig.until(
                lambda: rig.store.one(
                    "SELECT state FROM cancel_intents WHERE state='REGISTERED'"
                )
            )
            assert (
                len(rig.s0.activations) == 1
                and rig.store.one("SELECT admission FROM attempts")[0] == "ADMITTED"
            ), seed
            state = rig.store.execution(rig.store.one("SELECT * FROM attempts"))
            assert state["cancel"]["state"] in ("ACCEPTED", "COMPLETED"), seed
            rig.until(
                lambda: (
                    rig.store.execution(rig.store.one("SELECT * FROM attempts"))[
                        "state"
                    ]
                    == "CANCELED"
                )
            )
            assert normalized() == baseline, seed
            rig.s1.faults.clear()
