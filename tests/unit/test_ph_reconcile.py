import json

import pytest
from policy_harness.contracts.operations import Valid
from policy_harness.reconcile import absence_proven


def frozen(r):
    while not (
        row := r.store.db.execute(
            "SELECT * FROM attempts WHERE state='FROZEN'"
        ).fetchone()
    ):
        assert r.driver.step()
    return row


@pytest.mark.parametrize("status", ["PENDING", "REJECTED", "ADMITTED"])
def test_reconcile_ledger_states(rig, status):
    r = rig
    row = frozen(r)
    r.provider.next_status = status
    r.provider.inject("createExecution", "after", 502)
    assert r.driver.step() and r.driver.step()
    events = r.api.stream_task_events("user", r.task)
    assert events[-1]["data"]["status"] == status
    assert (
        r.store.db.execute(
            "SELECT state FROM attempts WHERE inv=?", (row["inv"],)
        ).fetchone()[0]
        == status
    )
    if status == "REJECTED":
        r.driver.run_until_idle()
        assert r.store.task(r.task)["state"] == "FAILED"
        assert (
            next(
                e
                for e in r.api.stream_task_events("user", r.task)
                if e["kind"] == "verification"
            )["data"]["checks"]["accepted"]
            == "FALSE"
        )
    assert r.provider.activations == int(status == "ADMITTED")


def test_reconcile_absence_requires_fresh_complete_read(rig):
    r = rig
    row = frozen(r)
    inv = json.loads(row["invocation"])
    r.provider.inject("createExecution", "before", 404)
    r.executor.reconciler.prior_grants = lambda i, e: (
        i["invocation_id"] not in r.s0.prior_grants
    )
    r.driver.run_until_idle()
    early = r.api.stream_task_events("user", r.task)[-1]["data"]
    assert early["status"] == "ABSENT"
    r.clock.advance(inv["start_deadline"]["t"] - r.clock.now().t)
    assert not absence_proven(inv, early, r.clock, lambda i, e: True)
    r.clock.advance(1)
    assert r.driver.step()
    late = r.api.stream_task_events("user", r.task)[-1]["data"]
    assert not absence_proven(inv, late, r.clock, lambda i, e: False)
    for field, value in [
        ("checked_at", {**late["checked_at"], "uncertainty_ms": 1}),
        ("ledger_covered_from", {**inv["issued_at"], "t": inv["issued_at"]["t"] + 1}),
        ("checked_at", {**late["checked_at"], "clock_domain": "unmapped"}),
    ]:
        assert not absence_proven(
            inv, {**late, field: value}, r.clock, lambda i, e: True
        )
    assert r.store.task(r.task)["state"] == "REOBSERVE" and r.provider.activations == 0


@pytest.mark.parametrize("terminal_first", [True, False])
def test_reconcile_create_identity_and_cancel_merge(rig, terminal_first):
    r = rig
    a = frozen(r)
    assert r.driver.step()
    original = r.client.create(a["invocation"], key=a["key"])
    eid = original.value["execution_id"]
    inv = json.loads(a["invocation"])
    for changed in ({"idempotency_key": "other"}, {"invocation_id": "other"}):
        assert not isinstance(r.client.create({**inv, **changed}), Valid)
    assert r.provider.activations == 1
    if terminal_first:
        assert r.client.execution(eid).value["state"] == "SUCCEEDED"
    winners = []
    for key in ("c1", "c2", "c1"):
        cancel = {
            "protocol_version": "1.0.0",
            "execution_id": eid,
            "idempotency_key": key,
        }
        winners.append(r.client.cancel(eid, cancel, key=key).value["cancel"])
        r.clock.advance(1)
    assert winners[0] == winners[1] == winners[2]
    assert winners[0]["state"] == ("TOO_LATE" if terminal_first else "ACCEPTED")
