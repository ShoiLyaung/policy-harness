import json

import pytest
from policy_harness.contracts.operations import (
    Advice,
    ErrorPolicy,
    UncertainTransport,
    Valid,
)
from policy_harness.s1.client import CoreExecutionClient
from policy_harness.s1.port import RawReply


@pytest.mark.parametrize(
    "suppress", [False, True], ids=["empty-map", "all-non-retryable"]
)
def test_all_non_success_statuses(operations, port, example, suppress):
    statuses = (*range(100, 200), *range(300, 600))
    rules = {
        (op, status): Advice(True, True)
        for op in operations.specs
        for status in statuses
    }
    client = CoreExecutionClient(
        operations, port, ErrorPolicy(rules) if suppress else None
    )
    iv = example("invocation.pick-red-cup")
    cancel = {"protocol_version": "1.0.0", "execution_id": "e", "idempotency_key": "c"}
    calls = {
        "getHealth": client.health,
        "listCapabilities": client.capabilities,
        "createExecution": lambda: client.create(iv),
        "lookupInvocation": lambda: client.lookup("i"),
        "getExecution": lambda: client.execution("e"),
        "cancelExecution": lambda: client.cancel("e", cancel, key="c"),
    }
    assert calls.keys() == operations.specs.keys()
    for op, call in calls.items():
        for status in statuses:
            port.exchange.return_value = RawReply(
                status, "application/problem+json", b'{"reason_code":"ledger/rejected"}'
            )
            outcome = call()
            assert isinstance(outcome, UncertainTransport), (op, status)
            assert (outcome.op, outcome.status, outcome.reason) == (
                op,
                status,
                "non_2xx",
            )
            assert outcome.problem == {"reason_code": "ledger/rejected"}
            assert outcome.advice == Advice(suppress, suppress)
    assert port.exchange.call_count == 2400

    # A caller can still reconcile after any advice, even for the same identity.
    rejected = {
        "protocol_version": "1.0.0",
        "status": "REJECTED",
        "invocation_id": iv["invocation_id"],
        "reason_code": "admission/rejected",
    }
    port.exchange.return_value = RawReply(
        201, "application/json", json.dumps(rejected).encode()
    )
    result = client.create(iv)
    assert isinstance(result, Valid) and result.value == rejected
    stamp = iv["issued_at"]
    absent = {
        "protocol_version": "1.0.0",
        "status": "ABSENT",
        "invocation_id": "i",
        "checked_at": stamp,
        "ledger_covered_from": stamp,
        "core_evidence": {
            "availability": "UNAVAILABLE",
            "checked_at": stamp,
            "reason_code": "body/offline",
        },
    }
    port.exchange.return_value = RawReply(
        200, "application/json", json.dumps(absent).encode()
    )
    result = client.lookup("i")
    assert isinstance(result, Valid) and result.value == absent
