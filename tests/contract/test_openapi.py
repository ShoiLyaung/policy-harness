import json
from pathlib import Path

import openapi_spec_validator
import yaml
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

CONTRACT = Path(__file__).resolve().parents[2] / "contracts/v1"
SPEC_FILE = CONTRACT / "openapi.yaml"
SPEC = yaml.safe_load(SPEC_FILE.read_text())
PATHS = SPEC["paths"]
CREATE = "/v1/executions"
EXECUTION = CREATE + "/{id}"
CANCEL = EXECUTION + "/cancel"
LOOKUP = "/v1/invocations/{invocation_id}"
BASE = SPEC_FILE.as_uri()
REGISTRY = Registry().with_resources(
    (path.as_uri(), Resource.from_contents(json.loads(path.read_text())))
    for path in (CONTRACT / "schemas").glob("*.json")
)


def local(obj):
    if "$ref" not in obj:
        return obj
    pointer = obj["$ref"]
    assert pointer.startswith("#/")
    value = SPEC
    for token in pointer[2:].split("/"):
        value = value[token]
    return value


def check_refs(obj):
    if isinstance(obj, list):
        for item in obj:
            check_refs(item)
    elif isinstance(obj, dict):
        if "$ref" in obj:
            ref = obj["$ref"]
            if ref.startswith("#"):
                local(obj)
            else:
                assert ref.startswith("./schemas/")
                REGISTRY.resolver(BASE).lookup(ref)
        for child in obj.values():
            check_refs(child)


def validator(path, method, request=False):
    op = PATHS[path][method]
    body = op["requestBody"] if request else local(op["responses"]["200"])
    schema = body["content"]["application/json"]["schema"]
    return Draft202012Validator({"$id": BASE, **schema}, registry=REGISTRY)


def examples(prefix):
    paths = sorted((CONTRACT / "examples").glob(prefix + ".*.json"))
    assert paths, prefix
    return [json.loads(path.read_text()) for path in paths]


def test_binding():
    assert SPEC["openapi"].startswith("3.1.") and SPEC["info"]["version"] == "1.0.0-alpha.2"
    assert "securitySchemes" not in SPEC["components"]
    check_refs(SPEC)
    operations = {(method, path) for path, item in PATHS.items() for method in item if method != "parameters"}
    assert operations == {
        ("get", "/v1/health"),
        ("get", "/v1/capabilities"),
        ("post", CREATE),
        ("get", EXECUTION),
        ("post", CANCEL),
        ("get", LOOKUP),
    }
    for method, path in operations:
        op = PATHS[path][method]
        params = [local(p) for p in PATHS[path].get("parameters", []) + op.get("parameters", [])]
        for p in params:
            if p["in"] == "path":
                assert "{" + p["name"] + "}" in path and p["required"]
        if method == "post":
            header = next(p for p in params if p["in"] == "header" and p["name"] == "Idempotency-Key")
            assert header["required"] == (path == CANCEL) and op["requestBody"]["required"]
        schema = local(op["responses"]["default"])["content"]["application/problem+json"]["schema"]
        problems = Draft202012Validator({"$id": BASE, **schema}, registry=REGISTRY)
        assert problems.is_valid({"reason_code": "transport/conflict", "status": 409})
        assert not problems.is_valid({"reason_code": "conflict"})


def test_lookup_query_parameters():
    params = [local(p) for p in PATHS[LOOKUP].get("parameters", []) + PATHS[LOOKUP]["get"]["parameters"]]
    query = {p["name"]: p for p in params if p["in"] == "query"}
    id_schema = {"$ref": "./schemas/common.schema.json#/$defs/Id"}
    assert {"body_id", "resource_ids"} <= query.keys()
    assert query["body_id"]["schema"] == id_schema
    resources = query["resource_ids"]
    assert resources["schema"] == {"type": "array", "uniqueItems": True, "items": id_schema}
    assert resources["style"] == "form" and resources["explode"] is True


def test_health():
    response = validator("/v1/health", "get")
    health = {
        "status": "ok",
        "protocol_version": "1.0.0",
        "supported_versions": ["1.0.0"],
        "profiles": ["core-execution"],
    }
    response.validate(health)
    assert not response.is_valid({**health, "unknown": True})
    assert not response.is_valid({**health, "supported_versions": ["unknown"]})


def test_operation_examples():
    validator("/v1/capabilities", "get").validate(examples("capability"))
    for invocation in examples("invocation"):
        validator(CREATE, "post", request=True).validate(invocation)
    for execution in examples("execution"):
        validator(EXECUTION, "get").validate(execution)
    running = json.loads((CONTRACT / "examples/execution.running.json").read_text())
    canceled = json.loads((CONTRACT / "examples/execution.canceled-after-correction.json").read_text())
    cancel_response = validator(CANCEL, "post")
    assert not cancel_response.is_valid(running)
    cancel_response.validate(canceled)
    missing_time = {k: v for k, v in canceled["cancel"].items() if k != "requested_at"}
    assert not cancel_response.is_valid({**canceled, "cancel": missing_time})
    cancel = {
        "protocol_version": running["protocol_version"],
        "execution_id": running["execution_id"],
        "idempotency_key": "cancel.1",
    }
    validator(CANCEL, "post", request=True).validate(cancel)
    for status in ("PENDING", "REJECTED", "ADMITTED", "ABSENT"):
        record = {k: running[k] for k in ("protocol_version", "invocation_id")}
        record["status"] = status
        if status == "ADMITTED":
            record["execution_id"] = running["execution_id"]
        if status == "REJECTED":
            record["reason_code"] = "admission/rejected"
        lookup = validator(LOOKUP, "get")
        assert not lookup.is_valid(record)
        lookup.validate(
            {
                **record,
                "checked_at": running["updated_at"],
                "ledger_covered_from": running["admitted_at"],
                "core_evidence": running["core_evidence"],
            }
        )
        assert validator(CREATE, "post").is_valid(record) == (status != "ABSENT")


def test_openapi_31():
    openapi_spec_validator.validate(SPEC, base_uri=BASE)
