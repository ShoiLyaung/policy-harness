import json

import pytest
from policy_harness.contracts.operations import (
    Advice,
    ErrorPolicy,
    UncertainTransport,
    Valid,
)
from policy_harness.s1.port import RawReply


@pytest.mark.parametrize(
    "suppress", [False, True], ids=["empty-map", "all-non-retryable"]
)
@pytest.mark.parametrize(
    "success_body", [False, True], ids=["problem", "correlated-success"]
)
def test_all_non_success_statuses(
    guarded_client, operations, port, example, suppress, success_body
):
    statuses = (*range(100, 200), *range(300, 600))
    rules = {
        (op, status): Advice(True, True)
        for op in operations.specs
        for status in statuses
    }
    client = guarded_client(operations, port, ErrorPolicy(rules) if suppress else None)
    iv = example("invocation.pick-red-cup")
    execution = example("execution.running")
    eid = execution["execution_id"]
    cancel = {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": "c"}
    calls = {
        "getHealth": client.health,
        "listCapabilities": client.capabilities,
        "createExecution": lambda: client.create(iv),
        "lookupInvocation": lambda: client.lookup("i"),
        "getExecution": lambda: client.execution(eid),
        "cancelExecution": lambda: client.cancel(eid, cancel, key="c"),
    }
    assert calls.keys() == operations.specs.keys()
    admission = {
        "protocol_version": "1.0.0",
        "status": "PENDING",
        "invocation_id": iv["invocation_id"],
    }
    bodies = {
        "getHealth": {
            "protocol_version": "1.0.0",
            "status": "ok",
            "profiles": ["core-execution"],
            "supported_versions": ["1.0.0"],
        },
        "listCapabilities": [example("capability.acquire-object")],
        "getExecution": execution,
        "cancelExecution": example("execution.canceled-after-correction"),
        "createExecution": admission,
        "lookupInvocation": {
            **admission,
            "invocation_id": "i",
            "checked_at": iv["issued_at"],
            "ledger_covered_from": iv["issued_at"],
            "core_evidence": execution["core_evidence"],
        },
    }
    problem = {"reason_code": "ledger/unavailable"}
    for op, call in calls.items():
        media = "application/json" if success_body else "application/problem+json"
        payload = json.dumps(bodies[op] if success_body else problem).encode()
        if success_body:
            port.exchange.return_value = RawReply(200, media, payload)
            assert isinstance(call(), Valid), op
        for status in statuses:
            diagnostic = {**problem, "status": status}
            port.exchange.return_value = RawReply(
                status,
                media,
                payload if success_body else json.dumps(diagnostic).encode(),
            )
            outcome = call()
            assert isinstance(outcome, UncertainTransport), (op, status)
            assert (outcome.op, outcome.status, outcome.reason) == (
                op,
                status,
                "non_2xx",
            )
            assert outcome.problem == (None if success_body else diagnostic)
            assert outcome.advice == Advice(
                suppress or (status < 500 and status != 429), suppress
            )
    assert port.exchange.call_count == 2400 + (6 if success_body else 0)

    # A caller can still reconcile after any advice, even for the same identity.
    rejected = {
        "protocol_version": "1.0.0",
        "status": "REJECTED",
        "invocation_id": iv["invocation_id"],
        "reason_code": "admission/resource_unavailable",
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
            "reason_code": "x-sim/offline",
        },
    }
    port.exchange.return_value = RawReply(
        200, "application/json", json.dumps(absent).encode()
    )
    result = client.lookup("i")
    assert isinstance(result, Valid) and result.value == absent
