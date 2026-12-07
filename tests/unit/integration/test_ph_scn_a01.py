from policy_harness.audit import trace
from policy_harness.plan import FixedPlanner

from ..scenario.loader import graph, load_case


def test_a01_normal(rig, scenarios_dir):
    case = load_case(scenarios_dir, "A01")
    plan = graph(case, rig.cards, "cup.red")
    rig.planner = FixedPlanner({1: plan})
    rig.intent["predicate"] = "sim/supported@1"
    task = rig.start()
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    records = trace(rig.store, task)
    sends = [r["data"] for r in records if r["kind"] == "create_send"]
    assert [s["plan_node_id"] for s in sends] == [
        "find",
        "approach",
        "acquire",
        "carry",
        "stage",
        "release",
        "withdraw",
    ]
    for s in sends:
        iid = s["invocation_id"]
        messages = [
            r
            for r in records
            if r["kind"] == "brief_delivery"
            and r["data"]["phase"]["invocation_id"] == iid
        ]
        send = next(
            r
            for r in records
            if r["kind"] == "create_send" and r["data"]["invocation_id"] == iid
        )
        assert messages[0]["seq"] < send["seq"]
        assert any(
            "execution_id" in r["data"]["phase"] and "operation" not in r["data"]
            for r in messages
        )
        assert messages[-1]["data"]["operation"] == "END"
    a, c, stage, release = sends[2:6]
    token = next(
        d["maintained_token"]
        for d in rig.s1.executions["exec." + a["invocation_id"]]["result"][
            "resource_dispositions"
        ]
        if d["resource_id"] == "RH"
    )
    for s, access in [(c, "DEPEND"), (stage, "DEPEND"), (release, "TAKEOVER")]:
        assert token in s["handoff_refs"]
        assert any(
            b["resource_id"] == "RH" and b["access"] == access for b in s["bindings"]
        )
    verified = [r["data"] for r in records if r["kind"] == "verification"]
    for phase in case["verification_boundaries"]["phases"]:
        eid = "exec." + next(
            s["invocation_id"] for s in sends if s["plan_node_id"] == phase
        )
        assert any(
            v["subject_ref"] == {"kind": "EXECUTION", "id": eid}
            and v["verdict"] == "SUCCESS"
            for v in verified
        )
    assert verified[-1]["subject_ref"] == {"kind": "TASK_REVISION", "id": task}
    assert rig.world.location["cup.red"] == "shelf" and rig.world.held is None


def test_scn_f01_lost(rig, scenarios_dir):
    from policy_harness.s1.port import RawReply

    from ..scenario.projection import project
    from ..scenario.vectors import check

    case = load_case(scenarios_dir, "A01")
    rig.planner = FixedPlanner({1: graph(case, rig.cards, "cup.red")})
    rig.intent["predicate"] = "sim/supported@1"
    task = rig.start()
    rig.until(
        lambda: rig.store.one(
            "SELECT 1 FROM attempts WHERE node='acquire' AND state='FROZEN'"
        )
    )
    rig.s1.faults["createExecution"].append(
        ("after", RawReply(503, "application/json", b"{}"))
    )
    rig.dispatch.send()
    assert (
        rig.store.one("SELECT view FROM attempts WHERE node='acquire'")[0] == "UNKNOWN"
    )
    rig.until(lambda: rig.api.query_task("operator", task)["state"] == "SUCCESS")
    a = rig.store.one("SELECT inv FROM attempts WHERE node='acquire'")
    records = [
        r for r in trace(rig.store, task) if r["data"].get("invocation_id") == a["inv"]
    ]
    check(
        case,
        "F01",
        project(
            records, {"lookup_read": "lookup_read", "execution_read": "execution_read"}
        ),
    )
    assert rig.s0.activations.count(a["inv"]) == 1
