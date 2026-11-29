import json
from pathlib import Path

import pytest
from policy_harness.contracts.errors import ContractConfigError
from policy_harness.contracts.operations import Valid
from policy_harness.contracts.registry import ContractRegistry
from policy_harness.s1.client import CoreExecutionClient
from policy_harness.s1.port import RawReply


def test_bundle_and_examples(contracts):
    registry = ContractRegistry.load()
    assert registry.root == contracts
    assert len(sorted((contracts / "schemas").glob("*.schema.json"))) == 18
    examples = sorted((contracts / "examples").glob("*.json"))
    assert len(examples) == 28
    for path in examples:
        value = json.loads(path.read_bytes())
        ref = "./schemas/" + path.name.split(".")[0] + ".schema.json"
        registry.validate(ref, value)
        round_trip = json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))
        registry.validate(ref, round_trip)
        assert value == round_trip, path.name


def test_registry_precedence(contracts, monkeypatch, tmp_path):
    monkeypatch.setenv("PH_CONTRACTS_DIR", str(tmp_path))
    with pytest.raises(ContractConfigError):
        ContractRegistry.load()
    assert ContractRegistry.load(contracts).root == contracts


def test_applicable_operation_examples(contracts, operations, port):
    client = CoreExecutionClient(operations, port)
    for path in sorted((contracts / "examples").glob("execution.*.json")):
        record = json.loads(path.read_bytes())
        port.exchange.return_value = RawReply(
            200, "application/json", path.read_bytes()
        )
        assert isinstance(client.execution(record["execution_id"]), Valid)
        if record["cancel"]["state"] != "NONE":
            body = {
                "protocol_version": "1.0.0",
                "execution_id": record["execution_id"],
                "idempotency_key": "k",
            }
            assert isinstance(
                client.cancel(record["execution_id"], body, key="k"), Valid
            )
    cards = [
        json.loads(p.read_bytes())
        for p in sorted((contracts / "examples").glob("capability.*.json"))
    ]
    port.exchange.return_value = RawReply(
        200, "application/json", json.dumps(cards).encode()
    )
    assert client.capabilities().value == cards
    for path in sorted((contracts / "examples").glob("invocation.*.json")):
        record = json.loads(path.read_bytes())
        port.exchange.return_value = RawReply(
            202,
            "application/json",
            json.dumps(
                {
                    "protocol_version": "1.0.0",
                    "status": "PENDING",
                    "invocation_id": record["invocation_id"],
                }
            ).encode(),
        )
        assert isinstance(client.create(path.read_bytes()), Valid)
        assert port.exchange.call_args.args[0].body == path.read_bytes()


def test_simulation_cards(contracts):
    registry = ContractRegistry.load(contracts)
    paths = sorted(Path(__file__).resolve().with_name("cards").glob("*.json"))
    assert {p.stem for p in paths} == {
        "locate_candidates",
        "move_unloaded",
        "stage_for_next_use",
        "release_to_support",
        "safe_putback_unknown_payload",
    }
    for path in paths:

        def reject_float(value, name=path.name):
            pytest.fail(f"{name}: float {value}")

        def check_keys(pairs):
            assert all(k.isascii() for k, _ in pairs)
            return dict(pairs)

        card = json.loads(
            path.read_bytes(), parse_float=reject_float, object_pairs_hook=check_keys
        )
        registry.validate("./schemas/capability.schema.json", card)
        roles = card["semantics"]["resources"]
        needs = card["monitoring_requirements"]["needs"]
        if all(r["access"] == "OBSERVE" for r in roles):
            assert all(not n["required"] for n in needs)
        if path.stem == "move_unloaded":
            assert all(r["kind"] != "END_EFFECTOR" for r in roles)
            assert all(n["slot"] != "contact_force_envelope" for n in needs)


def test_typed_ledger_views(contracts):
    from typing import get_args, get_type_hints

    from policy_harness.s1.client import AdmissionRecord, Execution, InvocationLookup

    schemas = contracts / "schemas"
    execution = json.loads((schemas / "execution.schema.json").read_bytes())
    defs = json.loads((schemas / "invocation.schema.json").read_bytes())["$defs"]
    ledger = defs["LedgerRecord"]
    for view, layers, field in (
        (Execution, [execution], "state"),
        (AdmissionRecord, [ledger, defs["AdmissionRecord"]], "status"),
        (InvocationLookup, [ledger, defs["InvocationLookup"]], "status"),
    ):
        required = set()
        properties = {}
        for layer in layers:
            required.update(layer.get("required", []))
            properties.update(layer["properties"])
        assert view.__required_keys__ == required
        assert view.__optional_keys__ == properties.keys() - required
        assert set(get_args(get_type_hints(view)[field])) == set(
            properties[field]["enum"]
        )


def test_path_metadata_and_malformed_operation(contracts):
    from policy_harness.contracts.operations import Operations

    registry = ContractRegistry.load(contracts)
    path = registry.openapi["paths"]["/v1/health"]
    path["summary"] = "Service status"
    path["x-extra"] = {}
    assert len(Operations(registry).specs) == 6
    del path["get"]["responses"]
    with pytest.raises(ContractConfigError):
        Operations(registry)
    path["get"] = None
    with pytest.raises(ContractConfigError):
        Operations(registry)


@pytest.mark.parametrize(
    ("pattern", "accepted", "rejected"),
    [
        (r"^\d\w\D\W$", "2_x!", "٢_x!"),
        (r"^[\d][\w][\D][\W]$", "2_x!", "2éx!"),
        (r"^[^\s]+$", "\x85", "a\ufeffb"),
        (r"^\s\S$", "\u2028x", "\x85x"),
        (r"^[$]\$$", "$$", "$$\n"),
    ],
)
def test_ecma_pattern_subset(contracts, pattern, accepted, rejected):
    from policy_harness.contracts.errors import LocalContractError

    validator = ContractRegistry.load(contracts).compile({"pattern": pattern})
    validator.validate(accepted)
    with pytest.raises(LocalContractError):
        validator.validate(rejected)


@pytest.mark.parametrize("location", ["openapi", "schema"])
def test_unsupported_pattern_at_load(contracts, tmp_path, location):
    import shutil

    root = tmp_path / "bundle"
    shutil.copytree(contracts, root)
    if location == "schema":
        path = root / "schemas/common.schema.json"
        schema = json.loads(path.read_bytes())
        schema["$defs"]["Id"]["pattern"] = "(?=unsupported)"
        path.write_text(json.dumps(schema))
    else:
        with (root / "openapi.yaml").open("a") as f:
            f.write('\nx-test: {pattern: "(?=unsupported)"}\n')
    with pytest.raises(ContractConfigError, match="unsupported"):
        ContractRegistry.load(root)
