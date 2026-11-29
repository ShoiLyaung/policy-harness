import pytest
from policy_harness.contracts.errors import LocalContractError


def test_parameter_binding(operations):
    eid = "exec.1"
    cancel = {"execution_id": eid, "idempotency_key": "c", "protocol_version": "1.0.0"}
    with pytest.raises(LocalContractError):
        operations.prepare("cancelExecution", path={"id": eid}, body=cancel)
    req = operations.prepare(
        "cancelExecution",
        path={"id": eid},
        headers={"IDEMPOTENCY-KEY": "c"},
        body=cancel,
    )
    assert req.headers["idempotency-key"] == "c"
