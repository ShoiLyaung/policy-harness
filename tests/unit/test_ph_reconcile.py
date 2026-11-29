import json

import pytest
from policy_harness.audit import trace
from policy_harness.contracts.operations import UncertainTransport, Valid
from policy_harness.s1.port import RawReply


def lost():
    return RawReply(
        503, "application/problem+json", b'{"reason_code":"transport/unavailable"}'
    )


def test_reconcile_absence_requires_fresh_proof(rig):
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.start()
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    a = rig.store.one("SELECT * FROM attempts")
    assert a["view"] == "UNKNOWN" and a["state"] == "RECONCILING"
    inv = json.loads(rig.store.one("SELECT payload FROM outbox")[0])
    rig.clock.advance(inv["start_deadline"]["t"] + 1)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "RECONCILING"
    rig.driver.reconciler.absence.excludes_prior = lambda invocation, body: True
    rig.s1.covered_from = 1
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "RECONCILING"
    rig.s1.covered_from = 0
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "ABSENT"
    assert rig.store.one("SELECT state FROM nodes")[0] == "REOBSERVE"


def test_reconcile_pending_and_rejected(rig):
    rig.s1.pending = True
    task = rig.start()
    rig.driver.run_until_idle()
    a = rig.store.one("SELECT * FROM attempts")
    assert a["admission"] == "PENDING"
    rig.s1.ledger[a["inv"]].update(status="REJECTED", reason_code="admission/profile")
    rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    verification = next(
        r["data"] for r in trace(rig.store, task) if r["kind"] == "verification"
    )
    assert (
        verification["checks"]["accepted"] == "FALSE"
        and verification["subject_ref"]["kind"] == "INVOCATION"
    )
    assert not rig.s0.activations


def test_reconcile_idempotent_create_and_cancel(rig):
    rig.start()
    rig.s1.auto_finish = False
    rig.until(lambda: bool(rig.s0.activations))
    iid = rig.s0.activations[0]
    inv = rig.s1.inputs[iid]
    assert isinstance(rig.client.create(inv), Valid)
    assert isinstance(
        rig.client.create({**inv, "idempotency_key": "other"}), UncertainTransport
    )
    assert len(rig.s0.activations) == 1
    eid = rig.s1.ledger[iid]["execution_id"]

    def cancel(k):
        return rig.client.cancel(
            eid,
            {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": k},
            key=k,
        ).value["cancel"]

    winner = cancel("first")
    assert winner["state"] == "ACCEPTED"
    rig.clock.advance(1)
    assert cancel("second") == cancel("first") == winner
    assert rig.client.execution(eid).value["cancel"]["state"] == "COMPLETED"
    assert cancel("third")["accepted_at"] == winner["accepted_at"]


def test_reconcile_too_late(rig):
    task = rig.start()
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    eid = next(iter(rig.s1.executions))
    body = {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": "late"}
    assert (
        rig.client.cancel(eid, body, key="late").value["cancel"]["state"] == "TOO_LATE"
    )


@pytest.mark.parametrize(
    "reply",
    [
        RawReply(200, "application/json", b"invalid"),
        RawReply(
            200,
            "application/json",
            b'{"protocol_version":"1.0.0","invocation_id":"other","status":"REJECTED","reason_code":"admission/profile"}',
        ),
    ],
)
def test_reconcile_corrupt_response_never_drives_ledger(rig, reply):
    rig.s1.faults["createExecution"].append(("after", reply))
    rig.s1.faults["lookupInvocation"].extend([("before", lost())] * 4)
    rig.start()
    for _ in range(4):
        rig.driver.run_until_idle()
        assert tuple(rig.store.one("SELECT admission,eid,view FROM attempts")) == (
            None,
            None,
            "UNKNOWN",
        )
        rig.clock.advance(rig.driver.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT admission FROM attempts")[0] == "ADMITTED"


def test_reconcile_pending_admission_after_restart(rig):
    rig.s1.pending = True
    rig.s1.auto_finish = False
    rig.start()
    rig.driver.run_until_idle()
    iid = next(iter(rig.s1.ledger))
    rig.restart()
    rig.s1.admit(iid)
    rig.until(lambda: rig.store.one("SELECT latest FROM attempts")[0] is not None)
    assert rig.s0.activations == [iid]
    assert sum(req.op == "createExecution" for req in rig.s1.calls) == 1
