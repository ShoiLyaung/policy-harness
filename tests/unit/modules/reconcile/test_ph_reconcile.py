import json

import pytest
from policy_harness.audit import trace
from policy_harness.contracts.operations import Valid
from policy_harness.s1.port import RawReply

from ...fakes.faults import lost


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
    rig.reconcile.absence.excludes_prior = lambda invocation, body: True
    rig.s1.covered_from = 1
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "RECONCILING"
    rig.s1.covered_from = 0
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "ABSENT"
    assert rig.store.one("SELECT state FROM nodes")[0] == "REOBSERVE"
    rig.world.retry_allowed = True
    rig.world.occluded = True
    rig.driver.run_until_idle()
    assert (
        rig.store.one("SELECT state FROM nodes")[0] == "REOBSERVE"
        and not rig.s0.activations
    )
    rig.world.occluded = False
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    assert (
        rig.api.query_task("operator", rig.task)["effects"][-1]["subject_ref"]["kind"]
        == "TASK_REVISION"
    )


def test_reconcile_pending_and_rejected(rig):
    rig.s1.pending = True
    task = rig.start()
    rig.driver.run_until_idle()
    a = rig.store.one("SELECT * FROM attempts")
    assert a["admission"] == "PENDING"
    rig.s1.ledger[a["inv"]].update(status="REJECTED", reason_code="admission/profile")
    rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    verification = next(
        r["data"] for r in trace(rig.store, task) if r["kind"] == "verification"
    )
    assert (
        verification["checks"]["accepted"] == "FALSE"
        and verification["subject_ref"]["kind"] == "INVOCATION"
    )
    assert not rig.s0.activations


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
        rig.clock.advance(rig.settings.poll_ns)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT admission FROM attempts")[0] == "ADMITTED"


@pytest.mark.parametrize("op", ["create", "lookup"])
def test_store_preserves_execution_mapping(rig, op):
    from policy_harness.canonical import jcs_bytes

    # A second validated reply can have been prepared from the pre-admission row.
    stale = rig.start_frozen()
    assert rig.dispatch.send()
    inv = rig.s1.inputs[stale["inv"]]
    eid = rig.s1.ledger[stale["inv"]]["execution_id"]
    if op == "create":
        request = rig.ops.prepare("createExecution", body=inv)
        value = dict(rig.s1.ledger[stale["inv"]])
    else:
        request = rig.ops.prepare(
            "lookupInvocation", path={"invocation_id": stale["inv"]}
        )
        value = dict(rig.client.lookup(stale["inv"]).value)
    value["execution_id"] = "different"
    reply = rig.ops.decode(
        request, RawReply(200, "application/json", jcs_bytes(value)), rig.client.policy
    )
    assert isinstance(reply, Valid)
    with pytest.raises(ValueError, match="mapping"), rig.store.transaction() as tx:
        if op == "create":
            tx.apply_admission(stale, reply)
        else:
            rig.reconcile.apply_lookup(tx, stale, reply, False)
    assert rig.store.one("SELECT eid FROM attempts")[0] == eid


def test_late_create_cannot_change_final_rejection(rig):
    from policy_harness.canonical import jcs_bytes

    stale = rig.start_frozen()
    rig.s1.pending = True
    rig.dispatch.send()
    inv = rig.s1.inputs[stale["inv"]]
    req = rig.ops.prepare("createExecution", body=inv)

    def reply(**fields):
        payload = {"protocol_version": "1.0.0", "invocation_id": stale["inv"], **fields}
        return rig.ops.decode(
            req,
            RawReply(200, "application/json", jcs_bytes(payload)),
            rig.client.policy,
        )

    with rig.store.transaction() as tx:
        tx.apply_admission(
            stale, reply(status="REJECTED", reason_code="admission/profile")
        )
    with pytest.raises(ValueError), rig.store.transaction() as tx:
        tx.apply_admission(stale, reply(status="ADMITTED", execution_id="late"))
    assert tuple(rig.store.one("SELECT admission,eid FROM attempts")) == (
        "REJECTED",
        None,
    )


def test_provider_rejects_conflict_from_independent_journal(rig, tmp_path):
    from contextlib import closing

    from policy_harness.contracts.operations import UncertainTransport
    from policy_harness.s1.client import CoreExecutionClient
    from policy_harness.store import Store

    a = rig.start_frozen()
    rig.dispatch.send()
    inv = rig.s1.inputs[a["inv"]]
    with closing(Store.open(tmp_path / "other-client.sqlite")) as other:
        client = CoreExecutionClient(
            rig.ops, rig.s1, freeze_mutation=other.freeze_mutation
        )
        conflict = client.create({**inv, "idempotency_key": "independent"})
    assert isinstance(conflict, UncertainTransport) and conflict.status == 409
    assert len(rig.s0.activations) == 1


def test_late_unproven_absence_preserves_proof(rig, monkeypatch):
    rig.start_frozen()
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.dispatch.send()
    rig.reconcile.absence.excludes_prior = lambda *_: True
    exchange = rig.s1.exchange

    def delayed(req):
        reply = exchange(req)
        if req.op == "lookupInvocation":
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            rig.clock.advance(2_000_000_000)
            assert rig.reconcile.step()
            assert rig.store.one("SELECT state FROM attempts")[0] == "ABSENT"
        return reply

    monkeypatch.setattr(rig.s1, "exchange", delayed)
    assert rig.reconcile.step()
    rig.restart()
    assert tuple(
        rig.store.one(
            "SELECT a.state,a.view,n.state FROM attempts a JOIN nodes n USING(task,rev,node)"
        )
    ) == ("ABSENT", "CURRENT", "REOBSERVE")
    assert not rig.s0.activations
