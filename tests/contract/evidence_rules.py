import copy
import hashlib
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema_specifications import REGISTRY as META
from referencing import Registry, Resource

contracts = Path(__file__).resolve().parents[2] / "contracts/v1"


def digest(b):
    return hashlib.sha256(b).hexdigest()


def dictionaries(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from dictionaries(child)
    elif isinstance(value, list):
        for child in value:
            yield from dictionaries(child)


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
from collections import Counter

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from jsonschema import ValidationError

bp = examples["body-profile.g1-inspire"]
res = {r["resource_id"]: r for r in bp["resources"]}
sensors = {r["sensor_id"]: r for r in bp["sensors"]}
profiles = {p["profile_id"]: p for p in bp["s0_profiles"]}
iv = examples["invocation.pick-red-cup"]
cards = {e["capability_id"]: e for n, e in examples.items() if n.startswith("capability.")}
cap = cards[iv["capability_ref"]["capability_id"]]
counter = Counter()


class Ineligible(ValueError):
    pass


def must(condition, reason):
    if not condition:
        raise Ineligible(reason)


def denied(label, operation, contains):
    try:
        operation()
    except (Ineligible, ValidationError) as exc:
        assert contains in str(exc), (label, str(exc))
        counter["negative"] += 1
        return
    raise AssertionError("unexpected admission: " + label)


def expect(label, actual, expected):
    assert actual == expected, (label, actual, expected)
    counter["positive" if expected else "negative"] += 1


def canonical(data):
    return json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def signed_card(data):
    data = copy.deepcopy(data)
    data.pop("schema_digest", None)
    data["schema_digest"] = "sha256:" + digest(canonical(data))
    return data


def by_id(rows, key):
    result = {r[key]: r for r in rows}
    must(len(result) == len(rows), "duplicate " + key)
    return result


def numeric_bounds(r):
    return type(r.get("min")) in (int, float) and type(r.get("max")) in (int, float) and r["min"] <= r["max"]


def register_body(body):
    validator("body-profile").validate(body)
    rs = by_id(body["resources"], "resource_id")
    by_id(body["sensors"], "sensor_id")
    for resource in rs.values():
        must(set(resource.get("axis_roles", {}).values()) <= set(resource["axes"]), "unknown role axis")
    for s in body["sensors"]:
        must(s["resource_id"] in rs, "unknown sensor resource")
        by_id(s.get("channels", []), "channel_id")
        for c in s.get("channels", []):
            measured = c.get("measured_resource_id", s["resource_id"])
            must(measured in rs, "unknown measured resource")
            if "axis_id" in c:
                must(c["axis_id"] in rs[measured]["axes"], "axis outside measured resource")
            must(numeric_bounds(c["range"]), "invalid raw range")
            if c.get("raw_type") == "INTEGER":
                must(all(type(v) is int for v in c["range"].values()), "noninteger range")
            fit = c.get("calibration_model", {}).get("fit", {})
            if "r2" in fit and "r2_min" in fit:
                must(fit["r2"] > fit["r2_min"], "fit below declared minimum")
    return rs


resource_kinds = set(schemas["common.schema.json"]["$defs"]["ResourceKind"]["anyOf"][0]["enum"])
information_kinds = set(schemas["common.schema.json"]["$defs"]["InformationKind"]["anyOf"][0]["enum"])
primary_fields = set(
    "profile_id resource_kind information_kind measurement_method sensing_location contact_localization available quantity raw_units raw_type raw_range channel_ids".split()
)
rule_id = "generic/contact_evidence_available@2"
profile_definitions = {}


def publish(card):
    """Independent consumer: only the public card and the standard predicate signature."""
    validator("capability").validate(card)
    must(signed_card(card)["schema_digest"] == card["schema_digest"], "card digest")
    roles = by_id(card["semantics"]["resources"], "role")
    compiled = []
    for pred in card["semantics"]["preconditions"]:
        if pred["id"] != rule_id:
            continue
        must(len(pred["args"]) == 3, "evidence rule arity")
        role, selector, alts = pred["args"]
        must(
            role in roles
            and isinstance(selector, dict)
            and primary_fields <= set(selector) <= primary_fields | {"channel_axis_roles"},
            "selector signature",
        )
        must(
            selector["resource_kind"] == roles[role]["kind"] and roles[role]["kind"] in resource_kinds,
            "wrong source role",
        )
        must(
            any(
                i["kind"] == selector["information_kind"] and i["source_role"] == role
                for i in card["semantics"]["information"]
            ),
            "missing source information",
        )
        ids = selector["channel_ids"]
        m = selector.get("channel_axis_roles")
        must(ids and len(ids) == len(set(ids)), "selector channel ids")
        if selector["sensing_location"] in ("ACTUATOR_AXIAL", "JOINT_TORQUE"):
            must(m is not None, "selector requires axis roles")
        if m is not None:
            must(len(ids) == len(m) == len(set(m.values())) and set(ids) == set(m), "selector axis map")
        must(
            selector["available"] is True
            and selector["raw_type"] in ("INTEGER", "NUMBER")
            and numeric_bounds(selector["raw_range"]),
            "selector raw contract",
        )
        key = card["provider_id"], selector["profile_id"]
        defined = digest(canonical(selector))
        must(profile_definitions.setdefault(key, defined) == defined, "inconsistent selector revision")
        by_id(alts, "profile_id")
        for alt in alts:
            must(set(alt["input_kinds"]) <= information_kinds, "unknown alternative input")
            if alt["validation_status"] == "VALIDATED":
                must(bool(alt.get("validation_record_ref")), "alternative record required")
        compiled.append((role, selector, alts))
    must(bool(compiled), "required evidence rule absent")
    return compiled


def bound_primary(body, rs, role, selector, bindings):
    """Verify the candidate's wiring before considering availability, fallback or normalization."""
    must(role in bindings, "source role unbound")
    rid = bindings[role]
    r = rs[rid]
    must(r["kind"] == selector["resource_kind"], "wrong resource kind")
    expected_roles = selector.get("channel_axis_roles")
    ids = selector["channel_ids"]
    candidates = []
    for s in body["sensors"]:
        channels = s.get("channels", [])
        measured = [c.get("measured_resource_id", s["resource_id"]) for c in channels]
        if rid != s["resource_id"] and rid not in measured:
            continue
        if selector["information_kind"] not in s["information"]:
            continue
        if any(
            s.get(k) != selector[k] for k in ("measurement_method", "sensing_location", "contact_localization")
        ):
            continue
        must([c["channel_id"] for c in channels] == ids, "missing, extra or misordered channel")
        must(all(v == rid for v in measured), "stream spans different measured resources")
        if expected_roles is not None:
            actual = r.get("axis_roles", {})
            must(all(expected_roles[k] in actual for k in ids), "body is missing an expected axis role")
            expected = [actual[expected_roles[k]] for k in ids]
            must(
                len(expected) == len(set(expected)) and set(expected) == set(r["axes"]),
                "axes not covered one-to-one",
            )
            must(
                all(c.get("axis_id") == axis for c, axis in zip(channels, expected, strict=True)),
                "channel-to-axis role mismatch",
            )
        for c in channels:
            must(
                c["units"] == selector["raw_units"] and c["quantity"] == selector["quantity"],
                "wrong wire quantity",
            )
            must(
                c.get("raw_type") == selector["raw_type"] and c["range"] == selector["raw_range"],
                "wrong encoding or raw range",
            )
        if s["available"]:
            candidates.append(s)
    must(len(candidates) <= 1, "ambiguous primary sensor")
    return candidates[0] if candidates else None


# Ephemeral trusted approval store. Synthetic approvals are never written to the design examples.
private = Ed25519PrivateKey.generate()
public = private.public_key()
records = {}


def approve(record):
    record = copy.deepcopy(record)
    ref = "sha256:" + digest(canonical(record))
    records[ref] = (record, private.sign(canonical(record)))
    return ref


def approved(ref, scope, requested, now):
    if not ref or ref not in records:
        return False
    record, attestation = records[ref]
    try:
        public.verify(attestation, canonical(record))
    except InvalidSignature:
        return False
    return (
        ref == "sha256:" + digest(canonical(record))
        and record["issuer"] == "fixture.site"
        and record["scope"] == scope
        and not record["revoked"]
        and record["from"] <= now < record["until"]
        and record["min"] <= requested <= record["max"]
    )


def approval_fixture(scope):
    return {
        "scope": scope,
        "issuer": "fixture.site",
        "from": 1,
        "until": 10,
        "revoked": False,
        "min": 0,
        "max": 7,
    }


context = {"unit_id": "fixture.unit.01", "contact_condition_ref": "fixture.contact.loaded@1", "now": 5}


def scope_of(body, rid, context, profile_id, purpose, inputs):
    return {
        "unit_id": context["unit_id"],
        "body_id": body["body_id"],
        "body_revision": body["profile_revision"],
        "resource_id": rid,
        "evidence_profile": profile_id,
        "purpose": purpose,
        "contact_condition_ref": context["contact_condition_ref"],
        "inputs": inputs,
    }


def threshold_scope(body, rid, s, c, selector, ctx):
    model = c.get("calibration_model", {})
    source = {
        "sensor_id": s["sensor_id"],
        "channel_id": c["channel_id"],
        "axis_id": c["axis_id"],
        "calibration_rev": s.get("calibration_rev"),
        "model_revision": model.get("revision"),
        "model_status": model.get("status"),
    }
    return scope_of(body, rid, ctx, selector["profile_id"], "THRESHOLD_N", [source])


def authorize_metric(body, rid, s, c, selector, ctx, force):
    model = c.get("calibration_model", {})
    must(
        model.get("status") != "UNCALIBRATED"
        and model.get("kind") == "LINEAR"
        and model.get("output_units") == "N",
        "UNCALIBRATED channel for absolute N",
    )
    must(
        approved(
            model.get("validation_record_ref"),
            threshold_scope(body, rid, s, c, selector, ctx),
            force,
            ctx["now"],
        ),
        "absolute-N approval absent or out of scope",
    )


def alternative_scope(card, body, bindings, role, desc, ctx):
    # These fixtures use camera and proprioception streams. Record the actual inputs and pinned calibration state.
    inputs = []
    for k in desc["input_kinds"]:
        info = next((i for i in card["semantics"]["information"] if i["kind"] == k), None)
        must(info is not None, "alternative information missing")
        role_id = info["source_role"]
        if role_id in ("reference", "invocation"):
            must(role_id in ctx, "context evidence missing")
            inputs.append({"kind": k, "ref": ctx[role_id]})
            continue
        target = bindings[role_id]
        candidates = [
            s
            for s in body["sensors"]
            if s["available"] and s["resource_id"] == target and k in s["information"]
        ]
        must(len(candidates) == 1, "alternative input missing or ambiguous")
        s = candidates[0]
        inputs.append(
            {
                "kind": k,
                "resource_id": target,
                "sensor_id": s["sensor_id"],
                "channel_id": "whole-stream",
                "calibration_rev": s.get("calibration_rev"),
                "model_revision": None,
            }
        )
    return scope_of(body, bindings[role], ctx, desc["profile_id"], "PROXY", inputs)


def resolve(card, body, bindings, ctx, *, metric=None, shape_supported=True):
    must(shape_supported, "negotiated body shape lacks mandatory metadata")
    rs = register_body(body)
    choices = []
    for role, selector, alts in publish(card):
        s = bound_primary(body, rs, role, selector, bindings)
        if s:
            if metric:
                chan, force = metric
                c = next(c for c in s["channels"] if c["channel_id"] == chan)
                authorize_metric(body, bindings[role], s, c, selector, ctx, force)
            choices.append(("PRIMARY", s["sensor_id"]))
            continue
        for alt in alts:
            if alt["validation_status"] != "VALIDATED":
                continue
            sc = alternative_scope(card, body, bindings, role, alt, ctx)
            if approved(alt.get("validation_record_ref"), sc, 0, ctx["now"]):
                choices.append(("FALLBACK", alt["profile_id"]))
                break
        else:
            raise Ineligible("no approved evidence path")
    return choices
