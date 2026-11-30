import pytest
from policy_harness.audit import trace


def test_outbox_fences_between_brief_and_send(rig):
    task = rig.start()
    rig.monitor.on_push = lambda: rig.api.cancel_task("operator", task, "stop")
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    records = trace(rig.store, task)
    denied = next(r["seq"] for r in records if r["kind"] == "dispatch_denied")
    revoked = next(
        r["seq"]
        for r in records
        if r["kind"] == "brief_delivery" and r["data"].get("operation") == "REVOKE"
    )
    assert denied < revoked
    assert (
        rig.store.one(
            "SELECT count(*) FROM attempts JOIN outbox USING(inv) JOIN briefs USING(inv)"
        )[0]
        == 1
    )


def test_outbox_stale_frozen_grounding(rig):
    task = rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts"))
    rig.clock.advance(251_000_000)
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    assert any(r["kind"] == "dispatch_denied" for r in trace(rig.store, task))


@pytest.mark.parametrize("gate", ["unlisted", "profile_revision", "wrong_observer"])
def test_concurrent_body_compatibility(rig, gate):
    from dataclasses import replace

    from policy_harness.plan import FixedPlanner, PlanGraph, PlanNode

    from .test_ph_reconcile import lost

    move = PlanNode(
        "move",
        "sim.move_unloaded",
        {"target_id": "cup.red", "destination_id": "shelf"},
        "sim/clear@1",
    )
    rig.planner = FixedPlanner({1: PlanGraph((move,), move.id)})
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.start()
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT state FROM attempts")[0] == "RECONCILING"
    rig.world.roles["arm"] = "LA"
    if gate == "profile_revision":
        rig.s0.profile["profile_revision"] = rig.s0.body_ref["profile_revision"] = "4"
        rig.resolver.authority = replace(
            rig.auth, grants=frozenset((b, "4", d) for b, _, d in rig.auth.grants)
        )
    pairs = [
        ("RA", "DRIVE"),
        ("LA", "DRIVE"),
        ("L", "MAINTAINED"),
        ("RH" if gate == "wrong_observer" else "E", "OBSERVE"),
    ]
    rig.s0.profile["compatible_combinations"] = (
        []
        if gate == "unlisted"
        else [
            {
                "combination_id": "pair",
                "conditions": [],
                "bindings": [
                    {"resource_id": rid, "role": rid, "access": access}
                    for rid, access in pairs
                ],
            }
        ]
    )
    second = rig.api.submit_task(
        "operator", "second", rig.intent, body=rig.s0.body_ref["body_id"]
    ).task_id
    rig.driver.run_until_idle()
    gap = rig.api.query_task("operator", second)["nodes"][0]["gap"]
    assert gap["reason"] == "resolver/body_combination"
    assert (
        not rig.s0.activations
        and sum(r.op == "createExecution" for r in rig.s1.calls) == 1
    )


@pytest.mark.parametrize("stage", ["prepare", "mutation-guard"])
@pytest.mark.parametrize("expires", ["lease", "deadline"])
def test_slow_preparation_respects_transport_window(rig, monkeypatch, stage, expires):
    import json

    rig.start_frozen()
    inv = json.loads(rig.store.one("SELECT payload FROM outbox")[0])
    duration = (
        rig.briefs.lease
        if expires == "lease"
        else inv["start_deadline"]["t"] - rig.clock.now().t
    )
    if stage == "prepare":
        prepare = rig.ops.prepare

        def slow(op, **kwargs):
            if op == "createExecution":
                rig.clock.advance(duration + 1)
            return prepare(op, **kwargs)

        monkeypatch.setattr(rig.ops, "prepare", slow)
    else:
        guard = rig.client.freeze_mutation

        def slow_guard(request):
            if request.op == "createExecution":
                rig.clock.advance(duration + 1)
            return guard(request)

        monkeypatch.setattr(rig.client, "freeze_mutation", slow_guard)
    exchange = rig.s1.exchange
    actual = []

    def observe(req):
        if req.op == "createExecution":
            actual.append(
                (rig.clock.now().t, rig.monitor.messages[-1]["valid_until"]["t"])
            )
        return exchange(req)

    monkeypatch.setattr(rig.s1, "exchange", observe)
    assert rig.executor.send()
    if expires == "deadline":
        assert (
            actual == [] and rig.store.one("SELECT state FROM attempts")[0] == "BLOCKED"
        )
    else:
        assert len(actual) == 1 and actual[0][0] < actual[0][1]
        assert len(rig.s0.activations) == 1


@pytest.mark.parametrize(
    "handed_off", [False, True], ids=["before-handoff", "after-handoff"]
)
def test_stale_withdraw_preserves_admitted_execution(rig, monkeypatch, handed_off):
    import json

    rig.s1.auto_finish = False
    a = rig.start_frozen()
    if handed_off:

        def win(point):
            if point == "after_send_intent":
                raw = rig.store.one("SELECT payload FROM outbox")[0]
                reply = rig.client.create(raw, key=json.loads(raw)["idempotency_key"])
                with rig.store.transaction() as tx:
                    tx.apply_admission(a, reply)
                rig.clock.advance(2_000_000_000)

        rig.executor.cut = win
    else:
        resolve = rig.executor.resolve

        def win_before_validation(*args):
            monkeypatch.setattr(rig.executor, "resolve", resolve)
            rig.clock.advance(rig.briefs.period)
            assert rig.executor.send()
            return resolve(*args)

        monkeypatch.setattr(rig.executor, "resolve", win_before_validation)
    assert rig.executor.send()
    assert len(rig.s0.activations) == 1
    assert tuple(rig.store.one("SELECT state,admission FROM attempts")) == (
        "DISPATCHED",
        "ADMITTED",
    )
    assert rig.store.one("SELECT state FROM nodes")[0] == "WAIT"
