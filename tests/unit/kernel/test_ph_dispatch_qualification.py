import pytest


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("predicate", None),
        ("predicate", "unregistered syntax"),
        ("forbidden_targets", None),
        ("forbidden_targets", "cup.blue"),
        ("forbidden_targets", ["invalid id"]),
        ("target_id", {}),
    ],
)
def test_invalid_intent_is_never_accepted(rig, field, value):
    intent = dict(rig.intent)
    if value is None:
        del intent[field]
    else:
        intent[field] = value
    count = rig.store.one("SELECT count(*) FROM id_allocations")[0]
    with pytest.raises(ValueError):
        rig.api.submit_task(
            "operator", "invalid", intent, body=rig.s0.body_ref["body_id"]
        )
    assert rig.store.one("SELECT count(*) FROM id_allocations")[0] == count
    assert not rig.store.one("SELECT 1 FROM tasks")


def test_failed_node_does_not_measure_terminal_goal(rig, monkeypatch):
    rig.intent["predicate"] = "sim/task_goal@1"
    rig.start()
    rig.world.effect = lambda inv: setattr(rig.world, "held", "cup.blue")
    measure = rig.world.measure

    def eligible_measure(task, rev, predicate, params):
        assert predicate != "sim/task_goal@1", (
            "goal measurement before successful node evidence"
        )
        return measure(task, rev, predicate, params)

    monkeypatch.setattr(rig.world, "measure", eligible_measure)
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "FAILED")
