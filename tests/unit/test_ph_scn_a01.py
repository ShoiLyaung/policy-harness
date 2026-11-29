import pytest

from .scenario.loader import fixed_graph, load_case
from .scenario.projection import records


@pytest.fixture
def a01(scenarios_dir, rig_factory):
    case = load_case(scenarios_dir, "A01")
    return rig_factory(lambda cards: {"primary": fixed_graph(case, cards, "cup.red")})


def test_a01_normal(a01):
    r = a01
    r.driver.run_until_idle()
    assert r.api.query_task("user", r.task)["state"] == "SUCCESS"
    events = r.api.stream_task_events("user", r.task)
    invs = [v["invocation"] for v in records(events, "attempt_frozen")]
    assert [v["plan_node_id"] for v in invs] == [
        "find",
        "approach",
        "acquire",
        "carry",
        "stage",
        "release",
        "withdraw",
    ]
    for inv in invs:
        identity = inv["invocation_id"]
        assert (
            r.trace.index(("BRIEF", identity))
            < r.trace.index(("CREATE", identity))
            < r.trace.index(("END", identity))
        )
    token = records(events, "execution_read")[2]["result"]["resource_dispositions"]
    held = next(d for d in token if d["resource_id"] == "RH")
    assert held["disposition"] == "MAINTAINED"
    for inv, access in zip(invs[3:6], ("DEPEND", "DEPEND", "TAKEOVER"), strict=True):
        assert held["maintained_token"] in inv["handoff_refs"]
        assert any(
            b["resource_id"] == "RH" and b["access"] == access for b in inv["bindings"]
        )
    assert "RH" not in r.s0.tokens and r.world.placed == "cup.red"
    verifies = records(events, "verification")
    for n in (2, 6):
        assert any(
            v["subject_ref"]
            == {"kind": "EXECUTION", "id": "exec." + invs[n]["invocation_id"]}
            for v in verifies
        )
    assert verifies[-1]["subject_ref"] == {"kind": "TASK_REVISION", "id": r.task}
    assert all(v["verdict"] == "SUCCESS" for v in verifies)


def test_a01_normal_wrong_cup(a01):
    a01.world.wrong_cup = True
    a01.driver.run_until_idle()
    assert a01.api.query_task("user", a01.task)["state"] == "FAILED"
    assert a01.provider.activations == 3


def test_f01_lost_receipt(a01, scenarios_dir):
    r = a01
    while not r.store.db.execute(
        "SELECT 1 FROM attempts WHERE node='acquire' AND state='FROZEN'"
    ).fetchone():
        assert r.driver.step()
    r.provider.auto_finish = False
    r.provider.inject("createExecution", "after", 503)
    for _ in range(3):
        assert r.driver.step()
    from .scenario.vectors import assert_vector, vector

    events = r.api.stream_task_events("user", r.task)
    identity = records(events, "uncertain_create")[-1]["invocation_id"]
    rows = {
        kind: next(
            (e["cursor"], e["data"])
            for e in events
            if e["kind"] == kind and e["data"]["invocation_id"] == identity
        )
        for kind in ("lookup_read", "execution_read")
    }
    assert_vector(vector(load_case(scenarios_dir, "A01"), "F01"), rows)
    assert r.provider.activations == 3 and r.trace.count(("CREATE", identity)) == 1


@pytest.mark.parametrize("receipt_first", [False, True])
def test_f01b_retry_budget(a01, example, attach_inbox, scenarios_dir, receipt_first):
    from .scenario.vectors import assert_vector, vector
    from .test_ph_retry_budget import exercise_f01b, setup_retry

    r = setup_retry(a01, attach_inbox)
    event = exercise_f01b(r, example, attach_inbox, receipt_first)
    logs = r.api.stream_task_events("user", r.task)

    def last(kind):
        return next(e for e in reversed(logs) if e["kind"] == kind)

    irq = last("event_ingested")
    applied = last("protection_ingested")
    assert (applied["cursor"] < irq["cursor"]) == receipt_first
    spent, deny, change, replan = (
        last(k)
        for k in (
            "budget_exhausted",
            "dispatch_denied",
            "condition_changed",
            "rearm_authorized",
        )
    )
    assert spent["data"]["used"] == spent["data"]["limit"] == 1
    assert (
        deny["data"]["event_id"] == event["event_id"]
        and replan["data"]["changed"] is True
    )
    assert_vector(
        vector(load_case(scenarios_dir, "A01"), "F01b"),
        {
            "irq": (irq["cursor"], irq["data"]),
            "applied": (applied["cursor"], applied["data"]),
            "spent": (spent["cursor"], {"同条件": "已耗尽"}),
            "deny": (deny["cursor"], {"同条件新调用": "未派发"}),
            "changed": (change["cursor"], {"工况": "变化已核实"}),
            "replan": (replan["cursor"], {"入口": "变化条件已对账"}),
        },
        external={"hold", "cause", "requested"},
    )
