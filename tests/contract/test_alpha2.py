import copy
import json
import re
import subprocess
from decimal import Decimal
from pathlib import Path

import pytest
import yaml
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "contracts/v1"
VECTORS = json.loads((Path(__file__).parent / "fixtures/alpha2-wire.json").read_bytes())
COMMON = json.loads((CONTRACT / "schemas/common.schema.json").read_bytes())["$defs"]


def test_reason_registry_and_status_matrix():
    spec = yaml.safe_load((CONTRACT / "openapi.yaml").read_bytes())
    codes = json.loads((CONTRACT / "reason-codes.json").read_bytes())
    schema_path = CONTRACT / "reason-codes.schema.json"
    schema = json.loads(schema_path.read_bytes()) | {"$id": schema_path.as_uri()}
    Draft202012Validator.check_schema(schema)
    registry = Registry().with_resources(
        (p.as_uri(), Resource.from_contents(json.loads(p.read_bytes())))
        for p in (CONTRACT / "schemas").glob("*.json")
    )
    Draft202012Validator(schema, registry=registry).validate(codes)
    assert {
        key.removeprefix("admission/") for key in codes if key.startswith("admission/")
    } == {
        "deadline_passed",
        "capability_mismatch",
        "body_mismatch",
        "resource_unavailable",
        "epoch_mismatch",
        "boot_fenced",
    }
    protocol = (ROOT / "docs/protocol-v1.md").read_text()
    for code, status in codes.items():
        assert f"| `{code}` | {status or '—'} |" in protocol
    for path in (CONTRACT / "examples").glob("*.json"):
        assert (
            set(re.findall(r'"reason_code"\s*:\s*"([^"]+)"', path.read_text()))
            <= codes.keys()
        )
    base = {"200", "400", "401", "403", "429", "500", "503", "504", "default"}
    extras = {
        "createExecution": {"201", "409"},
        "getExecution": {"404"},
        "cancelExecution": {"404", "409"},
    }
    used = set()
    for path in spec["paths"].values():
        for op in (v for k, v in path.items() if k != "parameters"):
            responses = op["responses"]
            assert responses.keys() == base | extras.get(op["operationId"], set())
            for status, response in responses.items():
                if status == "default" or int(status) < 400:
                    continue
                assert response["$ref"] == "#/components/responses/TransportError"
                for code in response["description"].split(" or "):
                    assert codes[code] == int(status)
                    used.add(code)
    assert used == {code for code, status in codes.items() if status is not None}


def test_portable_patterns_and_uint64_timestamps():
    for path in (CONTRACT / "schemas").glob("*.json"):
        assert not re.search(r"\\\\[dwb]", path.read_text())
    # Node is the independent ECMA-262 implementation, including end-of-input semantics.
    script = """
      const {defs, vectors} = JSON.parse(require('fs').readFileSync(0, 'utf8'));
      const id = new RegExp(defs.Id.pattern);
      const t = defs.Timestamp.properties.t;
      const valid = x => typeof x === 'string' && new RegExp(t.pattern).test(x)
        && (x.length < t.if.minLength || !new RegExp(t.then.not.pattern).test(x));
      if (vectors.invalid_ids.some(x => id.test(x)) || vectors.invalid_t.some(valid)
          || !vectors.valid_t.every(valid)) process.exit(1);
    """
    assert COMMON["Timestamp"]["properties"]["t"]["pattern"] == "^(0|[1-9][0-9]{0,19})$"
    subprocess.run(
        ["node", "-e", script],
        input=json.dumps({"defs": COMMON, "vectors": VECTORS}),
        text=True,
        check=True,
    )


def test_raw_json_vectors():
    def unique(pairs):
        if len(dict(pairs)) != len(pairs):
            raise ValueError("duplicate member")
        return dict(pairs)

    def number(token):
        value = Decimal(token)
        if (
            not value.is_finite()
            or value != Decimal(str(float(value)))
            or value == value.to_integral_value()
            and abs(value) >= 2**53
        ):
            raise ValueError("number outside wire precision")
        return value

    def decode(raw):
        return json.loads(
            raw,
            object_pairs_hook=unique,
            parse_float=number,
            parse_int=number,
            parse_constant=number,
        )

    for raw in VECTORS["invalid_json_values"]:
        with pytest.raises(ValueError):
            decode(raw)
    for raw in VECTORS["valid_json_values"]:
        decode(raw)


@pytest.mark.parametrize(
    ("field", "key", "other"),
    [
        ("resources", "resource_id", "owner"),
        ("recovery_clearances", "record_ref", "attestation"),
    ],
)
def test_duplicate_evidence_ids_in_either_order(field, key, other):
    props = COMMON["CoreEvidence"]["oneOf"][0]["properties"]
    snap = json.loads((CONTRACT / "examples/execution.running.json").read_bytes())[
        "core_evidence"
    ]
    if field == "resources":
        first = snap[field][0]
    else:
        first = {
            "record_ref": "clear.1",
            "fault_record_ref": "fault",
            "attestation": "proof",
            "cleared_resource_ids": ["hand"],
            "execution_id": "exec",
            "protection_epoch": 1,
            "controller_epoch": 1,
            "cleared_at": snap["captured_at"],
        }
    second = copy.deepcopy(first)
    second[other] = "other"
    assert props[field]["x-uniqueBy"] == [key]
    # A standard schema engine checks shape. Independently apply the contract's ID join.
    schemas = CONTRACT / "schemas"
    registry = Registry().with_resources(
        (p.as_uri(), Resource.from_contents(json.loads(p.read_bytes())))
        for p in schemas.glob("*.json")
    )
    validator = Draft202012Validator(
        {"$ref": (schemas / "common.schema.json").as_uri() + "#/$defs/CoreEvidence"},
        registry=registry,
    )

    def valid(rows):
        validator.validate({**snap, field: rows})
        identities = [tuple(row[k] for k in props[field]["x-uniqueBy"]) for row in rows]
        return len(identities) == len(set(identities))

    assert valid([first]) and valid([second])
    assert not valid([first, second]) and not valid([second, first])


def test_embodiment_shapes():
    registry = Registry().with_resources(
        (p.as_uri(), Resource.from_contents(json.loads(p.read_bytes())))
        for p in (CONTRACT / "schemas").glob("*.json")
    )

    def validator(name, fragment=""):
        uri = (CONTRACT / "schemas" / (name + ".schema.json")).as_uri()
        return Draft202012Validator({"$ref": uri + fragment}, registry=registry)

    for kind in ("ResourceKind", "InformationKind"):
        validate = validator("common", "#/$defs/" + kind)
        for value in ("avatar/hands", "x-lab/slot_1"):
            validate.validate(value)
        for value in ("HANDS", "avatar/", "/hands", "a/B", "avatar/two/parts"):
            assert not validate.is_valid(value)
    body = json.loads((CONTRACT / "examples/body-profile.g1-inspire.json").read_bytes())
    validate = validator("body-profile")
    for profiles in ([], ["avatar"], ["avatar@1", "avatar@1"], ["a@1.1"]):
        assert not validate.is_valid({**body, "embodiment_profiles": profiles})
    validate.validate({**body, "embodiment_profiles": ["physical-body@1", "avatar@1"]})
    reason = validator("common", "#/$defs/ReasonCode")
    assert reason.is_valid("x-lab/finished")
    assert not any(
        reason.is_valid(code) for code in ("harness/finished", "resolver/mismatch")
    )
