import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema_specifications import REGISTRY as META
from referencing import Registry, Resource


def test_body_compatibility():
    """fixtures/legacy is the frozen g1-inspire@2 snapshot from harness 674c47b for backward compatibility."""
    contracts = Path(__file__).resolve().parents[2] / "contracts/v1"
    schemas = {p.name: json.loads(p.read_text()) for p in (contracts / "schemas").glob("*.schema.json")}
    base = "https://contract.invalid/v1/"
    registry = (
        Registry()
        .combine(META)
        .with_resources((base + name, Resource.from_contents(value)) for name, value in schemas.items())
    )

    def validator(name):
        return Draft202012Validator(
            {"$ref": base + name + ".schema.json"}, registry=registry, format_checker=FormatChecker()
        )

    examples = {p.stem: json.loads(p.read_text()) for p in (contracts / "examples").glob("*.json")}
    bp = examples["body-profile.g1-inspire"]

    fixtures = Path(__file__).parent / "fixtures/legacy"
    legacy = json.loads((fixtures / "body-profile.g1-inspire.json").read_text())
    pre_schema = json.loads((fixtures / "body-profile.schema.json").read_text())
    oldreg = registry.with_resource(base + pre_schema["$id"], Resource.from_contents(pre_schema))
    oldreg = oldreg.with_resource(
        base + "common.schema.json",
        Resource.from_contents(json.loads((fixtures / "common.schema.json").read_text())),
    )
    oldv = Draft202012Validator({"$ref": base + "body-profile.schema.json"}, registry=oldreg)
    assert oldv.is_valid(legacy) and not oldv.is_valid(bp) and validator("body-profile").is_valid(legacy)
