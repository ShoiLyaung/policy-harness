import pytest


def test_api_identity_and_events(rig):
    r = rig
    assert r.api.submit_task("user", "submit", r.intent).task_id == r.task
    with pytest.raises(ValueError):
        r.api.submit_task("user", "submit", {**r.intent, "target": "other"})
    with pytest.raises(PermissionError):
        r.api.cancel_task("other", r.task, "cancel")
    events = r.api.stream_task_events("user", r.task)
    for _ in range(2):
        assert r.api.cancel_task("user", r.task, "cancel") == "REGISTERED"
    assert [
        e["kind"]
        for e in r.api.stream_task_events("user", r.task, events[-1]["cursor"])
    ] == ["cancel_registered"]
    r.driver.run_until_idle()
    assert r.provider.activations == 0
