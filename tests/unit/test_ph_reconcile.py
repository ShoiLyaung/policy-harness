import json

import pytest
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
    r.world.occluded = True
    r.driver.reobserve(r.task)
    assert r.store.task(r.task)["state"] == "REOBSERVE"
    r.world.occluded = False
    r.driver.reobserve(r.task)
    assert r.api.query_task("user", r.task)["nodes"] == {"find": "DONE"}
    assert r.store.task(r.task)["state"] == "SUCCESS" and r.provider.activations == 0


@pytest.mark.parametrize("terminal_first", [True, False])
def test_reconcile_create_identity_and_cancel_merge(rig, terminal_first):
    r = rig
    a = frozen(r)
    assert r.driver.step()
    original = r.client.create(a["invocation"], key=a["key"])
    eid = original.value["execution_id"]
    inv = json.loads(a["invocation"])
    from policy_harness.contracts.errors import LocalContractError

    from .test_ph_crash_matrix import restart

    restart(r)
    assert (
        r.client.create(json.dumps(inv, indent=2).encode(), key=a["key"]).value
        == original.value
    )
    creates = [
        request for request in r.provider.exchanges if request.op == "createExecution"
    ]
    assert len(creates) == 3 and all(
        req.body == a["invocation"] and req.headers["idempotency-key"] == a["key"]
        for req in creates
    )
    count = len(r.provider.exchanges)
    for changed in ({"idempotency_key": "other"}, {"invocation_id": "other"}):
        with pytest.raises(LocalContractError):
            r.client.create({**inv, **changed})
    assert len(r.provider.exchanges) == count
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
        if len(winners) == 1:
            restart(r)
        r.clock.advance(1)
    cancels = [req for req in r.provider.exchanges if req.op == "cancelExecution"]
    assert len(cancels) == 3 and cancels[0].body == cancels[2].body
    assert (
        cancels[0].headers["idempotency-key"]
        == cancels[2].headers["idempotency-key"]
        == "c1"
    )
    count = len(r.provider.exchanges)
    with pytest.raises(LocalContractError):
        r.client.cancel(eid, {**cancel, "reason_code": "user/changed"}, key="c1")
    assert len(r.provider.exchanges) == count
    assert winners[0] == winners[1] == winners[2]
    assert winners[0]["state"] == ("TOO_LATE" if terminal_first else "ACCEPTED")


@pytest.mark.parametrize("unstable_first", [False, True])
def test_duplicate_absence_evidence(rig, unstable_first):
    from policy_harness.model import timestamp

    r = rig
    inv = json.loads(frozen(r)["invocation"])
    r.clock.advance(inv["start_deadline"]["t"] - r.clock.now().t + 1)
    view = r.s0.evidence()
    rid = inv["bindings"][0]["resource_id"]
    row = next(x for x in view["resources"] if x["resource_id"] == rid)
    view["resources"].insert(
        0 if unstable_first else len(view["resources"]), {**row, "stable": "FALSE"}
    )
    lookup = {
        "core_evidence": view,
        "checked_at": timestamp(r.clock),
        "ledger_covered_from": inv["issued_at"],
    }
    assert not absence_proven(inv, lookup, r.clock, lambda *_: True)


@pytest.mark.parametrize("op", ["create", "lookup"])
def test_store_preserves_execution_mapping(rig, op):
    from policy_harness.s1.port import RawReply

    r = rig
    a = frozen(r)
    r.driver.step()
    doc = dict(r.provider.admissions[a["inv"]], execution_id="different")
    if op == "create":
        req = r.client.operations.prepare("createExecution", body=a["invocation"])
        apply = r.store.apply_admission
    else:
        req = r.client.operations.prepare(
            "lookupInvocation", path={"invocation_id": a["inv"]}
        )
        doc.update(
            core_evidence=r.s0.evidence(),
            checked_at=json.loads(a["invocation"])["issued_at"],
            ledger_covered_from=json.loads(a["invocation"])["issued_at"],
        )
        apply = r.store.apply_lookup
    reply = r.client.operations.decode(
        req,
        RawReply(200, "application/json", json.dumps(doc).encode()),
        r.client.policy,
    )
    with pytest.raises(ValueError, match="mapping"), r.store.transaction():
        apply(a["inv"], reply)
    assert (
        r.store.db.execute("SELECT execution FROM attempts").fetchone()[0]
        == "exec." + a["inv"]
    )


@pytest.mark.parametrize(
    "parallel", [False, True], ids=["single-terminal", "parallel-join"]
)
def test_each_proven_absence_resolves_and_task_success_is_verified(
    rig_factory, parallel, monkeypatch
):
    from dataclasses import replace

    from policy_harness.plan import PlanGraph, PlanNode

    from .test_ph_crash_matrix import restart

    node = PlanNode(
        "one",
        "sim.locate_candidates",
        "sim/find@1",
        {"target_id": "cup.red", "destination_id": "shelf"},
    )
    nodes = (
        (
            node,
            replace(node, id="two", predicate="sim/second@1"),
            replace(node, id="join", depends_on=("one", "two")),
        )
        if parallel
        else (node,)
    )
    r = rig_factory(lambda _: {"primary": PlanGraph(nodes, nodes[-1].id, "sim/find@1")})
    r.executor.reconciler.prior_grants = lambda i, v: (
        i["invocation_id"] not in r.s0.prior_grants
    )
    for _ in range(2 if parallel else 1):
        r.provider.inject("createExecution", "before", 503)
    r.driver.run_until_idle()
    r.clock.advance(1_000_000_000)
    r.driver.run_until_idle()
    assert r.store.db.execute(
        "SELECT COUNT(*) FROM attempts WHERE state='ABSENCE_PROVEN'"
    ).fetchone()[0] == (2 if parallel else 1)
    restart(r)
    if parallel:
        observe = r.world.observe
        with monkeypatch.context() as held:
            held.setattr(
                r.world,
                "observe",
                lambda task, p: None if p == "sim/find@1" else observe(task, p),
            )
            r.driver.reobserve(r.task)
        progress = r.api.query_task("user", r.task)["nodes"]
        assert progress["one"] == "REOBSERVE" and progress["two"] == "DONE"
        restart(r)
    r.driver.reobserve(r.task)
    r.driver.run_until_idle()
    task = r.api.query_task("user", r.task)
    assert task["nodes"] == {n.id: "DONE" for n in nodes}
    assert task["state"] == "SUCCESS"
    final = [
        v
        for v in task["verifications"]
        if v["subject_ref"] == {"kind": "TASK_REVISION", "id": r.task}
    ]
    assert (
        len(final) == 1
        and final[0]["verdict"] == "SUCCESS"
        and final[0]["predicates"][0]["evidence_refs"]
    )
    assert r.provider.activations == int(parallel)


def test_old_absence_success_requires_fresh_revision_proof(rig):
    from .test_ph_crash_matrix import restart

    r = rig
    frozen(r)
    r.executor.reconciler.prior_grants = lambda *_: True
    r.provider.inject("createExecution", "before", 503)
    r.driver.run_until_idle()
    r.clock.advance(1_000_000_000)
    r.driver.run_until_idle()
    with r.store.transaction():
        r.store.db.execute("UPDATE tasks SET state='SUCCESS'")
        r.store.db.execute("UPDATE nodes SET state='DONE'")
    restart(r)
    assert r.store.task(r.task)["state"] == "REOBSERVE"
    r.driver.reobserve(r.task)
    assert (
        r.api.query_task("user", r.task)["verifications"][-1]["subject_ref"]["kind"]
        == "TASK_REVISION"
    )
    assert r.provider.activations == 0
