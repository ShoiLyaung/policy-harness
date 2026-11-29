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
