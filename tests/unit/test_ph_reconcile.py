import json

import pytest
from policy_harness.audit import trace
from policy_harness.contracts.errors import LocalContractError
from policy_harness.contracts.operations import Valid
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


@pytest.mark.parametrize("terminal_first", [False, True], ids=["accepted", "too-late"])
def test_reconcile_idempotent_create_and_cancel(rig, terminal_first):
    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    iid = rig.s0.activations[0]
    inv = rig.s1.inputs[iid]
    eid = rig.s1.ledger[iid]["execution_id"]
    assert isinstance(rig.client.create(inv, key=inv["idempotency_key"]), Valid)
    rig.restart()
    assert (
        rig.client.create(
            json.dumps(inv, indent=2).encode(), key=inv["idempotency_key"]
        ).value
        == rig.s1.ledger[iid]
    )
    creates = [r for r in rig.s1.calls if r.op == "createExecution"]
    assert len(creates) == 3
    assert all(
        r.body == creates[0].body
        and r.headers["idempotency-key"] == inv["idempotency_key"]
        for r in creates
    )
    count = len(rig.s1.calls)
    for field in ("idempotency_key", "invocation_id"):
        with pytest.raises(LocalContractError):
            rig.client.create({**inv, field: "other"})
    assert len(rig.s1.calls) == count and len(rig.s0.activations) == 1
    if terminal_first:
        rig.s1.finish(eid)

    def cancel(k, **changes):
        return rig.client.cancel(
            eid,
            {
                "protocol_version": "1.0.0",
                "execution_id": eid,
                "idempotency_key": k,
                **changes,
            },
            key=k,
        ).value["cancel"]

    winner = cancel("first")
    rig.restart()
    rig.clock.advance(1)
    assert cancel("second") == cancel("first") == winner
    assert winner["state"] == ("TOO_LATE" if terminal_first else "ACCEPTED")
    cancels = [r for r in rig.s1.calls if r.op == "cancelExecution"]
    assert len(cancels) == 3 and cancels[0].body == cancels[-1].body
    assert (
        cancels[0].headers["idempotency-key"]
        == cancels[-1].headers["idempotency-key"]
        == "first"
    )
    count = len(rig.s1.calls)
    with pytest.raises(LocalContractError):
        cancel("first", reason_code="user/changed")
    assert len(rig.s1.calls) == count
    if not terminal_first:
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


@pytest.mark.parametrize("op", ["create", "lookup"])
def test_store_preserves_execution_mapping(rig, op):
    from policy_harness.canonical import jcs_bytes

    # A second validated reply can have been prepared from the pre-admission row.
    stale = rig.start_frozen()
    assert rig.executor.send()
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
            tx.apply_lookup(stale, reply, False)
    assert rig.store.one("SELECT eid FROM attempts")[0] == eid


@pytest.mark.parametrize(
    "parallel", [False, True], ids=["single-terminal", "parallel-join"]
)
def test_each_proven_absence_resolves_and_task_success_is_verified(
    rig, monkeypatch, parallel
):
    from copy import deepcopy
    from dataclasses import replace

    from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

    one = PlanNode(
        "one",
        "sim.locate_candidates",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/located@1",
    )
    two = replace(
        one, id="two", params={"target_id": "shelf", "destination_id": "cup.red"}
    )
    nodes = (
        (one, two, replace(one, id="join", depends=("one", "two")))
        if parallel
        else (one,)
    )
    rig.intent["predicate"] = one.effect
    rig.planner = FixedPlanner({1: PlanGraph(nodes, nodes[-1].id)})
    rig.start_frozen()
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.executor.send()
    if parallel:
        # Unknown dispatches on main fence every shared resource, including OBSERVE.
        sensor = deepcopy(
            next(r for r in rig.s0.profile["resources"] if r["resource_id"] == "E")
        )
        sensor["resource_id"] = "camera.second"
        rig.s0.profile["resources"].append(sensor)
        rig.world.roles["camera"] = sensor["resource_id"]
        rig.s1.faults["createExecution"].append(("before", lost()))
    rig.driver.run_until_idle()
    rig.clock.advance(2_000_000_000)
    rig.driver.reconciler.absence.excludes_prior = lambda *_: True
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT count(*) FROM attempts WHERE state='ABSENT'")[0] == (
        2 if parallel else 1
    )
    rig.restart()
    rig.world.retry_allowed = True
    measure = rig.world.measure
    with monkeypatch.context() as paused:

        def selective(task, revision, predicate, params):
            if predicate == "core/retry_permitted@1" and params == one.params:
                return rig.world.fact("UNKNOWN")
            return measure(task, revision, predicate, params)

        paused.setattr(rig.world, "measure", selective)
        if parallel:
            rig.until(
                lambda: (
                    rig.store.one("SELECT state FROM nodes WHERE node='two'")[0]
                    == "SUCCESS"
                )
            )
        rig.driver.run_until_idle()
        assert (
            rig.store.one("SELECT state FROM nodes WHERE node='one'")[0] == "REOBSERVE"
        )
        assert len(rig.s0.activations) == int(parallel)
    rig.restart()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    task = rig.api.query_task("operator", rig.task)
    assert all(n["state"] == "SUCCESS" for n in task["nodes"])
    final = [
        v
        for v in task["effects"]
        if v["subject_ref"] == {"kind": "TASK_REVISION", "id": rig.task}
    ]
    assert (
        len(final) == 1
        and final[0]["verdict"] == "SUCCESS"
        and final[0]["predicates"][0]["evidence_refs"]
    )


def test_old_absence_success_requires_fresh_revision_proof(rig):
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.start()
    rig.driver.reconciler.absence.excludes_prior = lambda *_: True
    rig.driver.run_until_idle()
    rig.clock.advance(2_000_000_000)
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "ABSENT"
    with rig.store.transaction() as tx:
        tx.db.execute("UPDATE tasks SET state='SUCCESS'")
        tx.db.execute("UPDATE nodes SET state='SUCCESS'")
    rig.restart()
    task = rig.api.query_task("operator", rig.task)
    assert task["state"] == "ACTIVE" and task["nodes"][0]["state"] == "REOBSERVE"
    assert not rig.s0.activations
    rig.world.retry_allowed = True
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    final = rig.api.query_task("operator", rig.task)["effects"][-1]
    assert (
        final["subject_ref"]["kind"] == "TASK_REVISION"
        and final["verdict"] == "SUCCESS"
    )


def test_delayed_cancel_read_cannot_reopen_closed_attempt(rig, monkeypatch):
    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.s1.faults["cancelExecution"].append(("after", lost()))
    assert rig.driver.reconciler.cancel()
    rig.clock.advance(rig.driver.poll_ns)
    exchange = rig.s1.exchange

    def in_flight(req):
        reply = exchange(req)
        if req.op == "getExecution":
            # Finish the ordinary poll and its verification while this read is in flight.
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            assert rig.driver.poll() and rig.driver.verify()
            assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"
        return reply

    monkeypatch.setattr(rig.s1, "exchange", in_flight)
    assert rig.driver.reconciler.cancel()
    assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"
    assert not rig.driver.verify()
    assert rig.store.one("SELECT count(*) FROM verifications")[0] == 1
    assert len([m for m in rig.monitor.messages if "operation" in m]) == 1
    # Exercise the accepted-read path with a legacy CLOSED/READ row as well.
    with rig.store.transaction() as tx:
        tx.db.execute("UPDATE cancel_intents SET state='READ',due=0")
    assert rig.driver.reconciler.cancel()
    assert rig.store.one("SELECT state FROM attempts")[0] == "CLOSED"


@pytest.mark.parametrize("reply_kind", ["admission", "lookup", "older-get"])
def test_late_reply_preserves_terminal_ledger(rig, reply_kind):
    rig.s1.auto_finish = False
    stale = rig.start_frozen()
    rig.executor.send()
    admitted = rig.store.one("SELECT * FROM attempts")
    inv, eid = admitted["inv"], admitted["eid"]
    admission = rig.client.create(rig.s1.inputs[inv])
    lookup = rig.client.lookup(inv)
    early = rig.client.execution(eid)
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.driver.run_until_idle()
    rig.until(lambda: rig.store.one("SELECT state FROM attempts")[0] == "CLOSED")
    current = rig.store.one("SELECT * FROM attempts")
    record = rig.store.execution(current)
    assert record["cancel"]["state"] == "COMPLETED"
    with rig.store.transaction() as tx:
        if reply_kind == "admission":
            tx.apply_admission(stale, admission)
        elif reply_kind == "lookup":
            tx.apply_lookup(stale, lookup, False)
        else:
            assert not tx.apply_execution(admitted, early)
    updated = rig.store.one("SELECT * FROM attempts")
    assert (updated["state"], updated["latest"], updated["view"]) == (
        "CLOSED",
        current["latest"],
        current["view"],
    )
    assert rig.store.execution(updated) == record


def test_late_create_cannot_change_final_rejection(rig):
    from policy_harness.canonical import jcs_bytes

    stale = rig.start_frozen()
    rig.s1.pending = True
    rig.executor.send()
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
    rig.executor.send()
    inv = rig.s1.inputs[a["inv"]]
    with closing(Store.open(tmp_path / "other-client.sqlite")) as other:
        client = CoreExecutionClient(
            rig.ops, rig.s1, freeze_mutation=other.freeze_mutation
        )
        conflict = client.create({**inv, "idempotency_key": "independent"})
    assert isinstance(conflict, UncertainTransport) and conflict.status == 409
    assert len(rig.s0.activations) == 1


@pytest.mark.parametrize("response", ["uncertain-create", "pending-create"])
def test_late_create_reply_preserves_settled_stop(rig, monkeypatch, response):
    from contextlib import closing

    from policy_harness.store import Store

    rig.s1.auto_finish = False
    a = rig.start_frozen()
    rig.s1.pending = response == "pending-create"
    exchange = rig.s1.exchange

    def late(req):
        reply = exchange(req)
        if req.op == "createExecution":
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            if response == "pending-create":
                assert rig.s1.admit(a["inv"])["status"] == "ADMITTED"
            assert rig.driver.reconciler.step()
            rig.api.cancel_task("operator", rig.task, "stop")
            assert (
                rig.driver.reconciler.cancel()
                and rig.driver.poll()
                and rig.driver.verify()
            )
            rig.driver.run_until_idle()
            assert rig.api.query_task("operator", rig.task)["state"] == "CANCEL_SETTLED"
            if response == "uncertain-create":
                return lost()
        return reply

    monkeypatch.setattr(rig.s1, "exchange", late)
    assert rig.executor.send()
    with closing(Store.open(rig.path)) as other:
        assert tuple(
            other.one(
                "SELECT a.state,a.view,a.admission,t.state FROM attempts a JOIN tasks t USING(task)"
            )
        ) == ("CLOSED", "CURRENT", "ADMITTED", "CANCEL_SETTLED")
    assert len(rig.s0.activations) == 1


def test_late_unproven_absence_preserves_proof(rig, monkeypatch):
    rig.start_frozen()
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.executor.send()
    rig.driver.reconciler.absence.excludes_prior = lambda *_: True
    exchange = rig.s1.exchange

    def delayed(req):
        reply = exchange(req)
        if req.op == "lookupInvocation":
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            rig.clock.advance(2_000_000_000)
            assert rig.driver.reconciler.step()
            assert rig.store.one("SELECT state FROM attempts")[0] == "ABSENT"
        return reply

    monkeypatch.setattr(rig.s1, "exchange", delayed)
    assert rig.driver.reconciler.step()
    rig.restart()
    assert tuple(
        rig.store.one(
            "SELECT a.state,a.view,n.state FROM attempts a JOIN nodes n USING(task,rev,node)"
        )
    ) == ("ABSENT", "CURRENT", "REOBSERVE")
    assert not rig.s0.activations


@pytest.mark.parametrize(
    "already_admitted", [False, True], ids=["new-admission", "known-handle"]
)
def test_pending_lookup_in_flight_does_not_quarantine_final_admission(
    rig, monkeypatch, already_admitted
):
    rig.s1.pending = not already_admitted
    a = rig.start_frozen()
    rig.executor.send()
    if already_admitted:
        rig.restart()
    exchange = rig.s1.exchange

    def release_after_admission(req):
        reply = exchange(req)
        if req.op == "lookupInvocation":
            monkeypatch.setattr(rig.s1, "exchange", exchange)
            if already_admitted:
                # The delayed lookup came from a lagging ledger replica.
                pending = {**json.loads(reply.body), "status": "PENDING"}
                del pending["execution_id"]
                reply = RawReply(200, "application/json", json.dumps(pending).encode())
            else:
                rig.s1.admit(a["inv"])
            assert rig.driver.reconciler.step() and rig.driver.poll()
            assert rig.store.one("SELECT admission FROM attempts")[0] == "ADMITTED"
        return reply

    monkeypatch.setattr(rig.s1, "exchange", release_after_admission)
    assert rig.driver.reconciler.step()
    assert tuple(rig.store.one("SELECT state,view,admission FROM attempts")) == (
        "DISPATCHED",
        "CURRENT",
        "ADMITTED",
    )
    assert not rig.store.one("SELECT 1 FROM task_events WHERE kind='ledger_conflict'")
