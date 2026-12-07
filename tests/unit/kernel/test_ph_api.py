import pytest
from policy_harness.model import RevisionPending


def test_api_idempotency_and_scope(rig):
    task = rig.start()
    assert rig.start() == task
    with pytest.raises(ValueError, match="conflict"):
        rig.api.submit_task("operator", "request", {}, body="other")
    with pytest.raises(PermissionError):
        rig.api.cancel_task("other", task, "key")
    assert isinstance(
        rig.api.query_task("operator", task, min_revision=2), RevisionPending
    )
    events, cursor = rig.api.stream_task_events("operator", task)
    assert events[0]["kind"] == "task_accepted"
    assert rig.api.cancel_task("operator", task, "cancel") == "REGISTERED"
    assert rig.api.cancel_task("operator", task, "cancel") == "REGISTERED"
    page, _ = rig.api.stream_task_events("operator", task, cursor)
    assert [e["kind"] for e in page] == ["cancel_registered"]
