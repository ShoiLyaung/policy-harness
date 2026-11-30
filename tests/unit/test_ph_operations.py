import json
from types import MappingProxyType
from unittest.mock import Mock

import pytest
from policy_harness.contracts.errors import LocalContractError
from policy_harness.contracts.operations import (
    Advice,
    Correlation,
    ErrorPolicy,
    UncertainTransport,
    Valid,
)
from policy_harness.s1.client import CoreExecutionClient
from policy_harness.s1.port import RawReply, TransportIOError


def reply(data):
    return RawReply(200, "application/json", json.dumps(data).encode())


def test_parameter_binding(guarded_client, operations, port, example):
    client = guarded_client(operations, port)
    iv = example("invocation.pick-red-cup")
    eid = "exec.1"
    cancel = {"execution_id": eid, "idempotency_key": "c", "protocol_version": "1.0.0"}
    for invalid in (
        lambda: client.create(iv, key="wrong"),
        lambda: client.create({"invocation_id": "only"}),
        lambda: client.create(b"{"),
        lambda: operations.prepare("cancelExecution", path={"id": eid}, body=cancel),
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
def test_invalid_success(guarded_client, operations, port, raw, reason):
    port.exchange.return_value = raw
    failure = guarded_client(operations, port).health()
    assert isinstance(failure, UncertainTransport) and failure.reason == reason


def test_overlays(guarded_client, operations, port, example):
    client = guarded_client(operations, port)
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
def test_execution_correlations(
    guarded_client, operations, port, example, operation, field
):
    client = guarded_client(operations, port)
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


def test_lookup_correlations(guarded_client, operations, port, example):
    client = guarded_client(operations, port)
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


def test_precision_before_schema(guarded_client, operations, port, example):
    client = guarded_client(operations, port)
    token = "0.99999999999999999"
    record = example("execution.running")
    record["revision"] = "token"
    raw = json.dumps(record).replace('"token"', token).encode()
    port.exchange.return_value = RawReply(200, "application/json", raw)
    assert client.execution(record["execution_id"]).reason == "json"
    iv = example("invocation.pick-red-cup")
    iv["attempt"] = "token"
    port.exchange.reset_mock()
    with pytest.raises(LocalContractError):
        client.create(json.dumps(iv).replace('"token"', token).encode())
    port.exchange.assert_not_called()


@pytest.mark.parametrize("wrap", [bytearray, memoryview])
def test_buffers_frozen(guarded_client, operations, port, example, wrap):
    client = guarded_client(operations, port)
    source = bytearray(b"[]")
    port.exchange.return_value = RawReply(200, "application/json", wrap(source))
    outcome = client.capabilities()
    source[:] = b"{}"
    assert isinstance(outcome, Valid) and outcome.value == [] and outcome.raw == b"[]"
    frozen = json.dumps(example("invocation.pick-red-cup")).encode()
    original = bytearray(frozen)
    client.create(wrap(original))
    original[0] = 0
    sent = port.exchange.call_args.args[0].body
    assert type(sent) is bytes and sent == frozen


@pytest.mark.parametrize(
    ("status", "media", "body", "reason", "reported"),
    [
        (200.5, "application/json", b"[]", "io", None),
        (True, "application/json", b"[]", "io", None),
        (99, "application/json", b"[]", "io", None),
        (600, "application/json", b"[]", "io", None),
        (200, None, b"[]", "media", 200),
        (409, None, b'{"reason_code":"transport/conflict"}', "non_2xx", 409),
        (200, "application/json", None, "json", 200),
    ],
)
def test_envelope_failures(
    guarded_client, operations, port, status, media, body, reason, reported
):
    port.exchange.return_value = RawReply(status, media, body)
    outcome = guarded_client(operations, port).capabilities()
    assert isinstance(outcome, UncertainTransport)
    assert (outcome.reason, outcome.status, outcome.problem) == (reason, reported, None)


@pytest.mark.parametrize(
    "fault", [RuntimeError("classifier"), {"status": "ABSENT"}, Advice(alert=1)]
)
@pytest.mark.parametrize("io", [True, False])
def test_classifier_failure_is_uncertain(guarded_client, operations, port, fault, io):
    policy = Mock(spec=ErrorPolicy)
    if isinstance(fault, Exception):
        policy.classify.side_effect = fault
    else:
        policy.classify.return_value = fault
    if io:
        port.exchange.side_effect = TransportIOError()
    else:
        port.exchange.return_value = RawReply(409, "application/json", b"[]")
    outcome = guarded_client(operations, port, policy).capabilities()
    assert isinstance(outcome, UncertainTransport)
    assert outcome.reason == ("io" if io else "non_2xx")
    assert type(outcome.advice) is Advice and outcome.advice == Advice(False, True)


@pytest.mark.parametrize(
    ("key", "advice"),
    [
        ("bad", Advice()),
        (("other", 500), Advice()),
        (("getHealth", "bad"), Advice()),
        (("getHealth", False), Advice()),
        (("getHealth", 404), Advice(1, True)),
        (("getHealth", None), {"status": "ABSENT"}),
    ],
)
def test_invalid_policy_configuration(key, advice):
    with pytest.raises(TypeError):
        ErrorPolicy({key: advice})


def test_port_local_oserror_propagates(guarded_client, operations, port):
    port.exchange.side_effect = OSError("local failure")
    with pytest.raises(OSError, match="local failure"):
        guarded_client(operations, port).health()


@pytest.mark.parametrize("bad", ["RA", b"RA", None, {"RA"}, iter(["RA"])])
def test_resource_ids_container(guarded_client, operations, port, bad):
    with pytest.raises(LocalContractError):
        guarded_client(operations, port).lookup("i", resource_ids=bad)
    port.exchange.assert_not_called()


def test_ecma_ids_at_each_boundary(guarded_client, operations, port, example):
    client = guarded_client(operations, port)
    iv = example("invocation.pick-red-cup")
    iv["idempotency_key"] = "id\n"
    with pytest.raises(LocalContractError):
        client.create(iv, key="id\n")
    with pytest.raises(LocalContractError):
        client.create(iv)
    for invalid in ("id\n", "a\ufeffb"):
        with pytest.raises(LocalContractError):
            client.execution(invalid)
    port.exchange.assert_not_called()
    record = example("execution.running")
    eid = record["execution_id"]
    port.exchange.return_value = reply({**record, "execution_id": "id\n"})
    assert client.execution(eid).reason == "schema"


def test_plain_mapping_and_encoding_errors(guarded_client, operations, port, example):
    client = guarded_client(operations, port)
    iv = example("invocation.pick-red-cup")
    cyclic = {}
    cyclic["self"] = cyclic
    for invalid in (cyclic, {"\ud800": 1}, {"nested": {1: 2}}, {"a": {1}}):
        with pytest.raises(LocalContractError):
            client.create(invalid)
    port.exchange.assert_not_called()
    iv["body_ref"] = MappingProxyType(iv["body_ref"])
    iv["bindings"] = tuple(iv["bindings"])
    port.exchange.return_value = reply(
        {
            "protocol_version": "1.0.0",
            "status": "PENDING",
            "invocation_id": iv["invocation_id"],
        }
    )
    assert isinstance(client.create(MappingProxyType(iv)), Valid)


def test_standalone_client_requires_durable_guard(operations, port, tmp_path, example):
    from policy_harness.store import Store

    with pytest.raises(TypeError):
        CoreExecutionClient(operations, port)
    path = tmp_path / "standalone.sqlite"
    iv = example("invocation.pick-red-cup")
    port.exchange.return_value = RawReply(503, "text/plain", b"")
    store = Store.open(path)
    try:
        client = CoreExecutionClient(
            operations, port, freeze_mutation=store.freeze_mutation
        )
        client.create(iv)
    finally:
        store.close()
    store = Store.open(path)
    try:
        client = CoreExecutionClient(
            operations, port, freeze_mutation=store.freeze_mutation
        )
        with pytest.raises(LocalContractError):
            client.create({**iv, "attempt": iv["attempt"] + 1})
        assert port.exchange.call_count == 1
    finally:
        store.close()


def test_uncommitted_stop_never_reaches_transport(rig):
    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.executor.send()
    a = rig.store.one("SELECT * FROM attempts")
    with rig.store.transaction() as tx:
        tx.ensure_cancel(a["inv"], a["eid"])
        intent = rig.store.one("SELECT * FROM cancel_intents")
        with pytest.raises(LocalContractError):
            rig.client.cancel(a["eid"], intent["payload"], key=intent["key"])
        tx.db.rollback()
    assert not rig.store.one("SELECT 1 FROM cancel_intents")
    assert not rig.s1.cancel_keys and not any(
        r.op == "cancelExecution" for r in rig.s1.calls
    )
