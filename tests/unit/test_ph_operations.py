import json

import pytest
from policy_harness.contracts.errors import LocalContractError
from policy_harness.contracts.operations import Correlation, UncertainTransport, Valid
from policy_harness.s1.client import CoreExecutionClient
from policy_harness.s1.port import RawReply, TransportIOError


def reply(data):
    return RawReply(200, "application/json", json.dumps(data).encode())


def test_parameter_binding(operations, port, example):
    client = CoreExecutionClient(operations, port)
    iv = example("invocation.pick-red-cup")
    eid = "exec.1"
    cancel = {"execution_id": eid, "idempotency_key": "c", "protocol_version": "1.0.0"}
    for invalid in (
        lambda: client.create(iv, key="wrong"),
        lambda: client.create({"invocation_id": "only"}),
        lambda: client.create(b"{"),
        lambda: client.cancel(eid, cancel, key=None),
        lambda: client.cancel(eid, cancel, key="wrong"),
        lambda: client.cancel("other", cancel, key="c"),
        lambda: client.execution("invalid id"),
        lambda: client.lookup("inv", resource_ids=("bad id",)),
    ):
        with pytest.raises(LocalContractError):
            invalid()
    port.exchange.assert_not_called()
    port.exchange.side_effect = TransportIOError()
    assert client.lookup("i", resource_ids=("RA", "RH"), body_id="b").reason == "io"
    req = port.exchange.call_args.args[0]
    assert req.query == {"body_id": "b", "resource_ids": ("RA", "RH")}
    req = operations.prepare(
        "cancelExecution",
        path={"id": eid},
        headers={"IDEMPOTENCY-KEY": "c"},
        body=cancel,
    )
    assert req.headers["idempotency-key"] == "c"


@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        (RawReply(200, "text/plain", b"{}"), "media"),
        (RawReply(200, "application/json", b"\xff"), "json"),
        (RawReply(200, "application/json", b'{"status":"ok","status":"bad"}'), "json"),
        (RawReply(200, "application/json", b"NaN"), "json"),
        (reply({"reason_code": "transport/conflict"}), "schema"),
    ],
)
def test_invalid_success(operations, port, raw, reason):
    port.exchange.return_value = raw
    failure = CoreExecutionClient(operations, port).health()
    assert isinstance(failure, UncertainTransport) and failure.reason == reason


def test_overlays(operations, port, example):
    client = CoreExecutionClient(operations, port)
    port.exchange.return_value = reply([example("capability.acquire-object"), {}])
    assert client.capabilities().reason == "schema"
    running = example("execution.running")
    eid = running["execution_id"]
    port.exchange.return_value = reply(running)
    assert isinstance(client.execution(eid), Valid)
    cancel = {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": "c"}
    assert client.cancel(eid, cancel, key="c").reason == "schema"
    iv = example("invocation.pick-red-cup")
    absent = {
        "protocol_version": "1.0.0",
        "invocation_id": iv["invocation_id"],
        "status": "ABSENT",
    }
    port.exchange.return_value = reply(absent)
    assert client.create(iv).reason == "schema"
    port.exchange.return_value = reply(
        {**absent, "status": "PENDING", "invocation_id": "other"}
    )
    assert client.create(iv).reason == "correlation"


@pytest.mark.parametrize("operation", ["execution", "cancel"])
@pytest.mark.parametrize(
    "field",
    [
        "execution_id",
        "invocation_id",
        "body_ref",
        "result.execution_id",
        "result.body_ref",
        "core_evidence.body_ref",
    ],
)
def test_execution_correlations(operations, port, example, operation, field):
    client = CoreExecutionClient(operations, port)
    record = example("execution.canceled-after-correction")
    eid = record["execution_id"]
    expected = Correlation(invocation_id=record["invocation_id"], **record["body_ref"])
    target = record
    parts = field.split(".")
    for part in parts[:-1]:
        target = target[part]
    if parts[-1] == "body_ref":
        target["body_ref"]["profile_revision"] = "other"
    else:
        target[parts[-1]] = "other"
    port.exchange.return_value = reply(record)
    cancel = {"protocol_version": "1.0.0", "execution_id": eid, "idempotency_key": "c"}
    outcome = (
        client.execution(eid, expected=expected)
        if operation == "execution"
        else client.cancel(eid, cancel, key="c", expected=expected)
    )
    assert outcome.reason == "correlation"


def test_lookup_correlations(operations, port, example):
    client = CoreExecutionClient(operations, port)
    running = example("execution.running")
    lookup = {
        "protocol_version": "1.0.0",
        "status": "ADMITTED",
        "execution_id": "e",
        "invocation_id": "i",
        "checked_at": running["updated_at"],
        "ledger_covered_from": running["admitted_at"],
        "core_evidence": running["core_evidence"],
    }
    port.exchange.return_value = reply(lookup)
    assert client.lookup("other").reason == "correlation"
    assert (
        client.lookup("i", expected=Correlation(execution_id="other")).reason
        == "correlation"
    )
    assert client.lookup("i", body_id="other").reason == "correlation"
    assert client.lookup("i", expected=Correlation(execution_id="e")).value == lookup


def test_decoder_only_construction():
    with pytest.raises(TypeError):
        Valid(object(), b"{}", "getHealth")
