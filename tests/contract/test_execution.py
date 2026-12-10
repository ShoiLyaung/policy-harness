import base64
import copy
import hashlib
import json
from collections import Counter
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from jsonschema import Draft202012Validator as V
from jsonschema_specifications import REGISTRY as META
from referencing import Registry, Resource


def test_execution():
    contracts = Path(__file__).resolve().parents[2] / "contracts/v1"
    sd = contracts / "schemas"
    ed = contracts / "examples"
    schemas = {p.name.split(".")[0]: json.loads(p.read_text()) for p in sd.glob("*.schema.json")}
    examples = {p.stem: json.loads(p.read_text()) for p in ed.glob("*.json")}
    base = "https://contract.invalid/v1/"
    registry = (
        Registry()
        .combine(META)
        .with_resources((base + s["$id"], Resource.from_contents(s)) for s in schemas.values())
    )
    counts = Counter()

    def validator(name, fragment=""):
        return V({"$ref": base + name + ".schema.json" + fragment}, registry=registry)

    def check(label, actual, expected=True, kind="rule"):
        if actual != expected:
            raise AssertionError(f"{label}: expected {expected}, got {actual}")
        counts[kind, expected] += 1

    def valid(label, name, value, expected=True, fragment=""):
        errors = list(validator(name, fragment).iter_errors(value))
        if expected and errors:
            raise AssertionError(f"{label}: {errors[0].json_path}: {errors[0].message}")
        check(label, not errors, expected, "schema")

    def edit(value, path, new=None, *, remove=False):
        value = copy.deepcopy(value)
        parent = value
        for field in path[:-1]:
            parent = parent[field]
        if remove:
            del parent[path[-1]]
        else:
            parent[path[-1]] = new
        return value

    def all_objects(x):
        if isinstance(x, dict):
            yield x
            for v in x.values():
                yield from all_objects(v)
        elif isinstance(x, list):
            for v in x:
                yield from all_objects(v)

    def canonical(x):
        return json.dumps(
            x, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode()

    assert set(schemas) >= set(
        "common body-profile capability invocation execution result verification event mode-request monitoring-brief brief-control clause-kind monitoring-clause-kinds observation-stream semantic-finding observation".split()
    )
    for name, schema in schemas.items():
        assert schema["$id"] == name + ".schema.json"
        assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
        V.check_schema(schema)
        resolver = registry.resolver(base + schema["$id"])
        for node in all_objects(schema):
            if isinstance(node.get("$ref"), str):
                resolver.lookup(node["$ref"])
    assert set(examples) >= set(
        (
            "body-profile.g1-inspire capability.acquire-object capability.move-payload "
            "capability.open-drawer capability.assemble-goal invocation.pick-red-cup execution.running "
            "execution.canceled-after-correction verification.success verification.unknown-occluded "
            "event.user-correction-interrupt mode-request.hold monitoring-brief.acquire monitoring-brief.parallel-branch monitoring-brief.locomote monitoring-brief.refresh-with-execution monitoring-brief.maintain-barrier brief-control.revoke clause-kind.motion-envelope observation-stream.hand-force observation-stream.controller-state semantic-finding.identity-mismatch event.baseline-fall-idle event.baseline-fall-unknown-intent event.rule-promoted-slow event.required-clause-coverage-lost event.required-clause-unarmed-grace-expired observation.utterance-new-request"
        ).split()
    )
    for name, example in examples.items():
        V(
            {"$ref": base + name.split(".")[0] + ".schema.json"},
            registry=registry,
            format_checker=V.FORMAT_CHECKER,
        ).validate(example)
    cards = {e["capability_id"]: e for n, e in examples.items() if n.startswith("capability.")}
    for card in cards.values():
        content = {k: v for k, v in card.items() if k != "schema_digest"}
        assert all(k.isascii() for ob in all_objects(content) for k in ob)
        assert all(not isinstance(v, float) for ob in all_objects(content) for v in ob.values())
        assert card["schema_digest"] == "sha256:" + hashlib.sha256(canonical(content)).hexdigest()
    iv = examples["invocation.pick-red-cup"]
    cap = cards[iv["capability_ref"]["capability_id"]]
    assert all(cap[k] == v for k, v in iv["capability_ref"].items())
    V(cap["parameter_schema"]).validate(iv["params"])
    end = examples["execution.canceled-after-correction"]
    running = examples["execution.running"]
    V(cap["result_schema"]).validate(end["result"]["outputs"])
    assert iv["invocation_id"] == end["invocation_id"] == running["invocation_id"]
    assert running["execution_id"] == end["execution_id"] and running["revision"] < end["revision"]
    print("DIGESTS: 4/4 SHA-256 and invocation pin verified")

    # The schema enforces per-row shape. This contract join uses an independent S0 record as authority.
    def historical_join(x, authority):
        r = x["result"]
        h = r["evidence"]["controller_summary"]
        ds = r["resource_dispositions"]
        if h != authority or not (x["execution_id"] == r["execution_id"] == h["execution_id"]):
            return False
        if (
            r["body_ref"] != x["body_ref"]
            or h["body_id"] != r["body_ref"]["body_id"]
            or r["quiescence"]["measured_state_ref"] != h["state_ref"]
        ):
            return False
        if ("started_at" in x) != h["activated"]:
            return False
        history = {v["resource_id"]: v for v in h["resources"]}
        proj = {d["resource_id"]: d for d in ds}
        if (
            history.keys() != proj.keys()
            or history.keys() != set(r["acquired_resources"])
            or len(history) != len(h["resources"])
            or len(proj) != len(ds)
        ):
            return False
        for rid, d in proj.items():
            s = history[rid]
            if (
                d["s0_record_ref"] != h["record_id"]
                or d["disposition"] != s["disposition"]
                or d["final_owner"] != s["final_owner"]
            ):
                return False
            if d.get("maintained_token") != s.get("maintained_token") or not s["grants"]:
                return False
            if x["state"] == "FAILED" and x["cancel"]["state"] == "ACCEPTED":
                if (d["disposition"] == "QUARANTINED") != (not s["settled"]):
                    return False
            if d["disposition"] == "TRANSFERRED":
                if (
                    d["recipient_owner"] != s["final_owner"]
                    or d["new_generation"] != s["final_generation"]
                    or d["new_generation"] <= max(g["generation"] for g in s["grants"])
                ):
                    return False
        return True

    def fault_fixture(activated):
        f = copy.deepcopy(end)
        r = f["result"]
        h = r["evidence"]["controller_summary"]
        f["execution_id"] = r["execution_id"] = h["execution_id"] = "fixture.fault." + str(int(activated))
        f["state"] = r["terminal_state"] = "FAILED"
        r["reason_code"] = "fault/controller"
        f["cancel"]["state"] = "ACCEPTED"
        del f["cancel"]["completed_at"]
        if not activated:
            del f["started_at"]
        r["acquired_resources"] = ["RA", "RH", "E"]
        h["activated"] = activated
        h["stable"] = False
        h["summary"] = "RA/RH 未证实停稳，E 的读权已独立归还。"
        h["record_id"] = "fixture.record." + str(int(activated))
        h["state_ref"] = r["quiescence"]["measured_state_ref"] = "fixture.stop." + str(int(activated))
        for s, d in zip(h["resources"], r["resource_dispositions"], strict=True):
            rid = s["resource_id"]
            assert rid == d["resource_id"]
            s["settled"] = rid == "E"
            s["disposition"] = d["disposition"] = "RELEASED" if s["settled"] else "QUARANTINED"
            s.pop("maintained_token", None)
            d.pop("maintained_token", None)
            d["s0_record_ref"] = h["record_id"]
        f["core_evidence"] = {
            "availability": "UNAVAILABLE",
            "reason_code": "fault/telemetry",
            "checked_at": f["terminal_at"],
        }
        return f

    pre = fault_fixture(False)
    post = fault_fixture(True)
    valid("pre-start fault, reserved accesses, no start time", "execution", pre)
    valid(
        "pre-start may not fabricate start time",
        "execution",
        edit(pre, ["started_at"], end["started_at"]),
        False,
    )
    valid("activated fault, recorded start time", "execution", post)
    valid("activated fault missing start time", "execution", edit(post, ["started_at"], remove=True), False)
    valid(
        "activation cannot be inferred from absence",
        "execution",
        edit(pre, ["result", "evidence", "controller_summary", "activated"], remove=True),
        False,
    )
    pre_empty = copy.deepcopy(pre)
    pre_empty["result"]["acquired_resources"] = []
    pre_empty["result"]["resource_dispositions"] = []
    pre_empty["result"]["evidence"]["controller_summary"]["resources"] = []
    valid("pre-start fault with no acquired accesses", "execution", pre_empty)
    for f in [pre, post]:
        h = copy.deepcopy(f["result"]["evidence"]["controller_summary"])
        check("mixed independent E and quarantined RA/RH", historical_join(f, h))
        # Each record has the authoritative settled flag. A changed projection must also agree with that history.
        valid(
            "unsettled S0 row incorrectly released",
            "execution",
            edit(f, ["result", "evidence", "controller_summary", "resources", 0, "disposition"], "RELEASED"),
            False,
        )
        valid(
            "settled S0 row incorrectly quarantined",
            "execution",
            edit(f, ["result", "evidence", "controller_summary", "resources", 2, "disposition"], "QUARANTINED"),
            False,
        )
        valid(
            "fault requires per-access evidence",
            "execution",
            edit(f, ["result", "evidence", "controller_summary", "resources", 0, "settled"], remove=True),
            False,
        )
        check(
            "rewritten independently settled projection",
            historical_join(edit(f, ["result", "resource_dispositions", 2, "disposition"], "QUARANTINED"), h),
            False,
        )
        check(
            "wrong unsettled projection",
            historical_join(edit(f, ["result", "resource_dispositions", 0, "disposition"], "RELEASED"), h),
            False,
        )
    for verdict in ("FAILED", "CANCELED"):
        completed = copy.deepcopy(end)
        completed["state"] = completed["result"]["terminal_state"] = verdict
        valid(
            "COMPLETED unstable " + verdict,
            "execution",
            edit(completed, ["result", "evidence", "controller_summary", "stable"], False),
            False,
        )
    other = copy.deepcopy(post)
    h = other["result"]["evidence"]["controller_summary"]
    d = other["result"]["resource_dispositions"][1]
    h["resources"][1].update(settled=True, disposition="MAINTAINED", maintained_token="hold.9")
    d.update(disposition="MAINTAINED", maintained_token="hold.9")
    valid("fault preserves independent maintained state", "execution", other)
    check("independent maintained token matches", historical_join(other, copy.deepcopy(h)))
    h["resources"][1].pop("maintained_token")
    d.pop("maintained_token")
    h["resources"][1].update(disposition="TRANSFERRED", final_owner="exec.next", final_generation=99)
    d.update(disposition="TRANSFERRED", recipient_owner="exec.next", new_generation=99, final_owner="exec.next")
    valid("fault preserves independent transfer", "execution", other)
    check("independent recipient/generation match", historical_join(other, copy.deepcopy(h)))
    for k in ["recipient_owner", "new_generation"]:
        valid(
            "transfer missing " + k,
            "execution",
            edit(other, ["result", "resource_dispositions", 1, k], remove=True),
            False,
        )
    all_q = copy.deepcopy(post)
    h = all_q["result"]["evidence"]["controller_summary"]
    h["resources"][2].update(settled=False, disposition="QUARANTINED")
    all_q["result"]["resource_dispositions"][2]["disposition"] = "QUARANTINED"
    valid("fully affected scope still supported", "execution", all_q)
    assert historical_join(all_q, h)
    print(
        "B2/B3: pre- and post-activation, reservations without activation, mixed/whole/empty acquired scopes, S0 history join, stable guard and transfers passed"
    )

    def stamp(t):
        return {"t": str(t), "clock_domain": "sim.trial-01", "uncertainty_ms": 1}

    # Authenticated scoped recovery: identical body snapshots before/after, only the independent receipt differs.
    signer = Ed25519PrivateKey.generate()
    public = signer.public_key()
    body = post["body_ref"]
    hist = post["result"]["evidence"]["controller_summary"]
    snapshot = copy.deepcopy(end["core_evidence"])
    snapshot["captured_at"] = stamp(1600000000)
    for row in snapshot["resources"]:
        row["stable"] = "TRUE"
        row["active_claims"] = []
        row["dependent_execution_ids"] = []
        row["protection_ids"] = []

    def signed_bytes(view, receipt):
        return canonical(
            {
                "body_ref": view["body_ref"],
                "source": view["source"],
                "clearance": {k: v for k, v in receipt.items() if k != "attestation"},
            }
        )

    receipt = {
        "record_ref": "s0.recovery.fixture.2",
        "fault_record_ref": hist["record_id"],
        "execution_id": post["execution_id"],
        "cleared_resource_ids": ["RA"],
        "controller_epoch": snapshot["controller_epoch"],
        "protection_epoch": snapshot["protection_epoch"],
        "cleared_at": stamp(1490000000),
    }
    receipt["attestation"] = base64.urlsafe_b64encode(signer.sign(signed_bytes(snapshot, receipt))).decode()
    after = {**snapshot, "recovery_clearances": [receipt]}

    def clearance_covers(view, fault, rid):
        if (
            view.get("availability") != "AVAILABLE"
            or view["boot_fenced"]
            or view["body_ref"] != fault["body_ref"]
        ):
            return False
        summary = fault["result"]["evidence"]["controller_summary"]
        outstanding = {s["resource_id"] for s in summary["resources"] if not s["settled"]}
        current = {r["resource_id"]: r for r in view["resources"]}.get(rid)
        if not current or current["stable"] != "TRUE" or current["protection_ids"] or current["active_claims"]:
            return False
        for r in view.get("recovery_clearances", []):
            try:
                public.verify(base64.urlsafe_b64decode(r["attestation"]), signed_bytes(view, r))
            except (ValueError, InvalidSignature):
                continue
            if (
                r["execution_id"] == fault["execution_id"]
                and r["fault_record_ref"] == summary["record_id"]
                and rid in r["cleared_resource_ids"]
                and set(r["cleared_resource_ids"]) <= outstanding
                and r["controller_epoch"] == view["controller_epoch"]
                and r["protection_epoch"] == view["protection_epoch"]
                and int(summary["captured_at"]["t"]) <= int(r["cleared_at"]["t"]) <= int(view["captured_at"]["t"])
            ):
                return True
        return False

    cf = "#/$defs/CoreEvidence"
    valid("pre-recovery core evidence", "common", snapshot, fragment=cf)
    valid("authenticated clearance shape", "common", after, fragment=cf)
    check("stable snapshot alone cannot clear fault", clearance_covers(snapshot, post, "RA"), False)
    check("matching authenticated clearance for arm", clearance_covers(after, post, "RA"))
    check("partial clearance cannot clear hand", clearance_covers(after, post, "RH"), False)
    check("clearance tied to original fault", clearance_covers(after, pre, "RA"), False)
    check(
        "amended scope no longer authentic",
        clearance_covers(edit(after, ["recovery_clearances", 0, "cleared_resource_ids"], ["RH"]), post, "RH"),
        False,
    )
    check(
        "stale clearance after controller reset",
        clearance_covers(edit(after, ["controller_epoch"], 4), post, "RA"),
        False,
    )
    check(
        "active protection remains binding",
        clearance_covers(edit(after, ["resources", 0, "protection_ids"], ["stop.new"]), post, "RA"),
        False,
    )
    other_identity = edit(after, ["source", "id"], "foreign.s0")
    check("authenticated body/source binding", clearance_covers(other_identity, post, "RA"), False)
    for k in ["record_ref", "fault_record_ref", "execution_id", "cleared_resource_ids", "attestation"]:
        valid(
            "incomplete recovery " + k,
            "common",
            edit(after, ["recovery_clearances", 0, k], remove=True),
            False,
            cf,
        )
    valid(
        "empty cleared set",
        "common",
        edit(after, ["recovery_clearances", 0, "cleared_resource_ids"], []),
        False,
        cf,
    )
    valid(
        "unavailable reading cannot carry a clearance",
        "common",
        {**post["core_evidence"], "recovery_clearances": [receipt]},
        False,
        cf,
    )

    ok = examples["verification.success"]
    unknown = examples["verification.unknown-occluded"]
    assert ok["supersedes"] == unknown["verification_id"] and ok["subject_ref"] == unknown["subject_ref"]
    subject = {"kind": "INVOCATION", "id": iv["invocation_id"]}
    denied = copy.deepcopy(unknown)
    denied["subject_ref"] = subject
    denied["checks"].update(accepted="FALSE", terminated="UNKNOWN")
    denied["verdict"] = "FAILED"
    pending = copy.deepcopy(denied)
    pending["checks"]["accepted"] = "UNKNOWN"
    pending["verdict"] = "UNKNOWN"
    valid("INVOCATION rejected", "verification", denied)
    valid("INVOCATION unresolved", "verification", pending)
    valid("INVOCATION all true and SUCCESS", "verification", edit(ok, ["subject_ref"], subject), False)
    valid(
        "INVOCATION may never claim admission TRUE",
        "verification",
        edit(pending, ["checks", "accepted"], "TRUE"),
        False,
    )
    valid(
        "INVOCATION cannot report SUCCESS even when unresolved",
        "verification",
        edit(pending, ["verdict"], "SUCCESS"),
        False,
    )
    valid(
        "confirmed execution may succeed",
        "verification",
        edit(ok, ["subject_ref"], {"kind": "EXECUTION", "id": "e1"}),
    )
    verification = copy.deepcopy(examples["verification.unknown-occluded"])
    verification.update(
        subject_ref={"kind": "INVOCATION", "invocation_id": "inv-x"},
        checks=dict.fromkeys(verification["checks"], "TRUE"),
        verdict="SUCCESS",
    )
    valid("neg2 invocation success", "verification", verification, False)
    valid(
        "neg unstable completed cancellation",
        "execution",
        edit(end, ["result", "evidence", "controller_summary", "stable"], False),
        False,
    )
    for event in ["event.required-clause-coverage-lost", "event.required-clause-unarmed-grace-expired"]:
        valid(
            "neg3 stop escalation",
            "event",
            edit(examples[event], ["payload", "requested_level"], "STOP_LATCHED"),
            False,
        )
    print(
        "B5/B6: authenticated scoped receipt distinguished otherwise identical core evidence; replay/tamper/partial clearance and admission-only verification checks passed"
    )

    bp = examples["body-profile.g1-inspire"]
    resources = {r["resource_id"]: r for r in bp["resources"]}
    profiles = {p["profile_id"]: p for p in bp["s0_profiles"]}
    assert {k: len(r["axes"]) for k, r in resources.items()} == {
        "E": 0,
        "LA": 7,
        "RA": 7,
        "LH": 6,
        "RH": 6,
        "W": 3,
        "L": 12,
    }
    assert next(r for r in cap["semantics"]["resources"] if r["role"] == "arm")["access"] == "DRIVE"
    # Round-1 regressions for admission-only cards, deadlines, lookups, effect evidence and bindings.
    mode = examples["mode-request.hold"]
    ev = examples["event.user-correction-interrupt"]
    assert mode["event_ref"] == ev["event_id"] and mode["related_execution_id"] == end["execution_id"]
    assert iv["safety"]["expected_protection_epoch"] == running["core_evidence"]["protection_epoch"] == 3
    assert mode["expected_protection_epoch"] == end["core_evidence"]["protection_epoch"] == 4
    assert (
        end["core_evidence"]["controller_epoch"]
        == end["result"]["quiescence"]["controller_epoch"]
        == running["core_evidence"]["controller_epoch"]
        == 3
    )
    for name, doc, ms in [
        ("invocation", iv, iv["timeout"]["start_within_ms"]),
        ("mode-request", mode, mode["apply_within_ms"]),
    ]:
        assert doc["issued_at"]["clock_domain"] == doc["start_deadline"]["clock_domain"]
        assert 0 < int(doc["start_deadline"]["t"]) - int(doc["issued_at"]["t"]) <= ms * 10**6
        for field in ["issued_at", "start_deadline"]:
            valid(name + " missing " + field, name, edit(doc, [field], remove=True), False)
    lookup = {
        "protocol_version": "1.0.0",
        "invocation_id": iv["invocation_id"],
        "checked_at": stamp(1700000000),
        "ledger_covered_from": stamp(0),
        "core_evidence": snapshot,
    }
    for status in ["PENDING", "REJECTED", "ADMITTED", "ABSENT"]:
        x = {**lookup, "status": status}
        if status == "ADMITTED":
            x["execution_id"] = end["execution_id"]
        if status == "REJECTED":
            x["reason_code"] = "precondition/failed"
        valid("four-way lookup " + status, "invocation", x, fragment="#/$defs/InvocationLookup")
        valid(
            "lookup requires core evidence",
            "invocation",
            edit(x, ["core_evidence"], remove=True),
            False,
            "#/$defs/InvocationLookup",
        )
    cancel = {
        "protocol_version": "1.0.0",
        "execution_id": end["execution_id"],
        "idempotency_key": "fixture.cancel",
    }
    valid(
        "cancel requires a key",
        "execution",
        edit(cancel, ["idempotency_key"], remove=True),
        False,
        "#/$defs/CancelRequest",
    )
    valid("keyed cancel", "execution", cancel, fragment="#/$defs/CancelRequest")
    valid(
        "active execution cannot have terminal result",
        "execution",
        edit(running, ["result"], end["result"]),
        False,
    )
    valid("mismatched terminal state", "execution", edit(end, ["result", "terminal_state"], "SUCCEEDED"), False)
    valid(
        "late cancel cannot overwrite accepted history",
        "execution",
        edit(post, ["cancel", "state"], "TOO_LATE"),
        False,
    )
    valid(
        "duplicate acquired id",
        "result",
        edit(end["result"], ["acquired_resources"], ["RA", "RH", "RA"]),
        False,
    )
    valid(
        "missing retained token",
        "result",
        edit(end["result"], ["resource_dispositions", 1, "maintained_token"], remove=True),
        False,
    )
    valid("acquired but no dispositions", "result", edit(end["result"], ["resource_dispositions"], []), False)
    valid(
        "missing frame",
        "invocation",
        edit(iv, ["targets", 0, "grounding", "pose_3d", "frame_id"], remove=True),
        False,
    )
    valid(
        "success requires physical proof",
        "verification",
        edit(ok, ["checks", "effect_holds"], "UNKNOWN"),
        False,
    )
    valid(
        "execution-only profiles cannot clear latch",
        "mode-request",
        edit(mode, ["bounded_params"], {"clear_latch": True}),
        False,
    )
    valid("arbitrary direct mode rejected", "mode-request", edit(mode, ["mode"], "RELEASE_GRIP"), False)
    slow = {**mode, "mode": "SLOW", "profile_id": "body.protect", "bounded_params": {"speed_scale": 0.25}}
    valid("bounded slow request", "mode-request", slow)
    V(profiles["body.protect"]["params_schema"]).validate(slow["bounded_params"])
    assert (
        "SLOW" in profiles["body.protect"]["allowed_verbs"]
        and "SLOW" not in profiles["hand.retain"]["allowed_verbs"]
    )
    producer = {"id": "s0.instance", "boot_id": "controller.01", "sequence": 4}
    pr = {
        "protocol_version": "1.0.0",
        "protection_id": "protect.04",
        "producer": producer,
        "event_ref": ev["event_id"],
        "level": "STOP_LATCHED",
        "scope": ev["scope"],
        "applied_at": stamp(1180000000),
        "protection_epoch": 4,
    }
    valid("applied protection receipt", "event", pr)
    valid("no producer on receipt", "event", edit(pr, ["producer"], remove=True), False)
    valid("latched stop without explicit scope", "event", edit(pr, ["scope", "resource_ids"], []), False)
    for state, times in [
        ("REQUESTED", []),
        ("ACCEPTED", ["accepted_at"]),
        ("APPLIED", ["accepted_at", "applied_at"]),
        ("REJECTED", ["rejected_at"]),
        ("EXPIRED", ["accepted_at", "applied_at", "expired_at"]),
        ("SUPERSEDED", ["accepted_at", "applied_at", "superseded_at"]),
    ]:
        m = {
            "protocol_version": "1.0.0",
            "request_id": mode["request_id"],
            "state": state,
            "actual_scope": ["RA"],
            "controller_epoch": 3,
            "protection_epoch": 4,
            "timestamps": {k: stamp(1400000000) for k in ["requested_at"] + times},
            "reason": "mode/transition",
        }
        if state in ("APPLIED", "EXPIRED", "SUPERSEDED"):
            m["measured_state_ref"] = "sample.mode"
        valid(state + " mode receipt", "mode-request", m)
    valid(
        "no mutable embedded input ref",
        "capability",
        edit(
            cap,
            ["parameter_schema"],
            {"type": "object", "properties": {"q": {"$ref": "https://mutable.invalid/x"}}},
        ),
        False,
    )
    valid(
        "no mutable embedded output ref",
        "capability",
        edit(
            cap,
            ["result_schema"],
            {"type": "object", "properties": {"q": {"$dynamicRef": "https://mutable.invalid/x"}}},
        ),
        False,
    )
    for card in cards.values():
        assert {"id": "generic/mounted_on@1", "args": ["hand", "arm"]} in card["semantics"]["preconditions"]
    assert resources["RH"]["parent_resource_id"] == "RA" and resources["LH"]["parent_resource_id"] != "RA"
    assert {l["resource_id"]: l["generation"] for l in running["leases"]} == {"RA": 11, "RH": 12}

    # Design traces for the two prose-only fences. These exercise the specified admission rules, not a running controller.
    frozen = iv["safety"]["expected_protection_epoch"]
    controller = running["core_evidence"]["controller_epoch"]
    after_reset = {"controller_epoch": controller + 1, "protection_epoch": frozen + 1}
    check("B1 outstanding reservation fenced", frozen == after_reset["protection_epoch"], False)
    check("B1 queued mode fenced before apply", frozen == after_reset["protection_epoch"], False)
    assert ev["producer"]["sequence"] == 17 and "蓝杯" in ev["payload"]["utterance"]
    old_cursor = 16
    first_retained = 18
    baseline = first_retained - 1
    highwater = 19

    def releasable(intent_ref, processed, body_accounted):
        return bool(
            intent_ref and sorted(processed) == list(range(baseline + 1, highwater + 1)) and body_accounted
        )

    check("B4 body state alone cannot reconstruct correction", releasable(None, [18, 19], True), False)
    check("B4 recovered intent with pending new event", releasable("intent.blue", [18], True), False)
    check(
        "B4 replay and body accounted after confirmation", releasable("user.reconfirmed.blue", [18, 19], True)
    )
    assert old_cursor == 16 and baseline == 17
    print("B1/B4: reset and lost-correction design traces passed; original contiguous cursor preserved")

    # Prior regression cases beyond the baseline envelopes.
    def before_deadline(request, now, budget):
        a = request["issued_at"]
        d = request["start_deadline"]
        return (
            a["clock_domain"] == d["clock_domain"] == now["clock_domain"]
            and 0 < int(d["t"]) - int(a["t"]) <= budget * 10**6
            and int(now["t"]) + now["uncertainty_ms"] * 10**6 < int(d["t"]) - d["uncertainty_ms"] * 10**6
        )

    for name, request, budget in [
        ("invocation", iv, iv["timeout"]["start_within_ms"]),
        ("mode", mode, mode["apply_within_ms"]),
    ]:
        check(
            name + " admitted before absolute deadline",
            before_deadline(request, stamp(int(request["issued_at"]["t"]) + 5 * 10**6), budget),
        )
        check(
            name + " late first delivery",
            before_deadline(request, stamp(int(request["start_deadline"]["t"]) + 1), budget),
            False,
        )
        check(
            name + " clock uncertainty overlap",
            before_deadline(request, stamp(int(request["start_deadline"]["t"]) - 10**6), budget),
            False,
        )

    def closed_absence(read_at, covered_from):
        d = iv["start_deadline"]
        issue = iv["issued_at"]
        return (
            read_at["clock_domain"]
            == d["clock_domain"]
            == issue["clock_domain"]
            == covered_from["clock_domain"]
            and int(read_at["t"]) - read_at["uncertainty_ms"] * 10**6 >= int(d["t"]) + d["uncertainty_ms"] * 10**6
            and int(covered_from["t"]) + covered_from["uncertainty_ms"] * 10**6
            <= int(issue["t"]) - issue["uncertainty_ms"] * 10**6
        )

    check("definitive post-deadline absence", closed_absence(stamp(1700000000), stamp(0)))
    check("early absence inconclusive", closed_absence(stamp(1550000000), stamp(0)), False)
    check(
        "retention gap makes absence inconclusive", closed_absence(stamp(1700000000), stamp(1450000000)), False
    )
    for k, val in [("ADMITTED", "execution_id"), ("REJECTED", "reason_code")]:
        valid(
            "lookup requires evidence for " + k,
            "invocation",
            {**lookup, "status": k},
            False,
            "#/$defs/InvocationLookup",
        )
    base_result = end["result"]
    auth = copy.deepcopy(base_result["evidence"]["controller_summary"])
    valid("standalone result", "result", base_result)
    valid(
        "nonempty dispositions require actual acquisition",
        "result",
        edit(base_result, ["acquired_resources"], []),
        False,
    )
    valid(
        "actual acquisition requires controller record",
        "result",
        edit(base_result, ["evidence", "controller_summary", "resources"], []),
        False,
    )
    valid(
        "actual resource requires grant history",
        "result",
        edit(base_result, ["evidence", "controller_summary", "resources", 0, "grants"], []),
        False,
    )
    valid(
        "missing S0 row reference",
        "result",
        edit(base_result, ["resource_dispositions", 0, "s0_record_ref"], remove=True),
        False,
    )
    for loc, v in [
        (["resource_dispositions", 0, "s0_record_ref"], "foreign"),
        (["evidence", "controller_summary", "body_id"], "foreign"),
        (["execution_id"], "foreign"),
        (["resource_dispositions", 0, "final_owner"], "foreign"),
    ]:
        check(
            "history rejects misattributed " + str(loc),
            historical_join(edit(end, ["result"] + loc, v), auth),
            False,
        )
    duplicate = copy.deepcopy(end)
    duplicate["result"]["resource_dispositions"].append(
        {**base_result["resource_dispositions"][0], "final_owner": "conflict"}
    )
    check("two dispositions for one acquired access", historical_join(duplicate, auth), False)
    check(
        "missing shared access in result history",
        historical_join(
            edit(end, ["result", "resource_dispositions"], base_result["resource_dispositions"][:2]), auth
        ),
        False,
    )
    check("false empty historical ledger", historical_join(pre_empty, auth), False)
    for field, value in [("new_generation", 10), ("recipient_owner", "wrong")]:
        wrong = edit(other, ["result", "resource_dispositions", 1, field], value)
        check(
            "bad transfer " + field,
            historical_join(wrong, other["result"]["evidence"]["controller_summary"]),
            False,
        )
    valid(
        "no current core evidence on execution", "execution", edit(end, ["core_evidence"], remove=True), False
    )
    valid(
        "stop fault is not settled",
        "execution",
        edit(post, ["result", "evidence", "controller_summary", "stable"], True),
        False,
    )
    for card, expected in [
        (cap, True),
        (examples["capability.assemble-goal"], False),
        ({**cap, "interaction": "PREDICTION"}, False),
    ]:
        check(
            "execution kind eligibility",
            card["interaction"] == "EXECUTION"
            and card["semantics"]["composition"] in ["ATOMIC", "PROVIDER_COMPOSITE"],
            expected,
        )

    def pair(bindings):
        role = {b["role"]: b["resource_id"] for b in bindings}
        return resources[role["hand"]].get("parent_resource_id") == role["arm"]

    check("right-hand mount", pair(iv["bindings"]))
    check("crossed mount", pair(edit(iv["bindings"], [1, "resource_id"], "LH")), False)
    left = [{**b, "resource_id": {"RA": "LA", "RH": "LH", "E": "E"}[b["resource_id"]]} for b in iv["bindings"]]
    check("left crossed mount", pair(edit(left, [1, "resource_id"], "RH")), False)

    def acceptable_block(grants, seq):
        expected = {l["resource_id"]: l["generation"] for l in running["leases"]}
        return seq > 10 and expected == grants

    check("two correct grant generations", acceptable_block({"RA": 11, "RH": 12}, 11))
    check("bad hand generation", acceptable_block({"RA": 11, "RH": 11}, 11), False)
    check("missing hand grant", acceptable_block({"RA": 11}, 11), False)
    check("replayed block", acceptable_block({"RA": 11, "RH": 12}, 10), False)
    valid("invalid mode scope", "mode-request", edit(slow, ["bounded_params", "speed_scale"], 0), False)
    valid("receipt without its own sequence", "event", edit(pr, ["producer", "sequence"], remove=True), False)
    valid(
        "applied mode without state evidence",
        "mode-request",
        edit(m, ["measured_state_ref"], remove=True),
        False,
    )
    valid("invalid extension key", "capability", edit(cap, ["extensions"], {"private": {}}), False)
    geometry = {
        "type": "object",
        "properties": {
            "xyz": {"type": "array", "minItems": 3, "maxItems": 3, "items": {"type": "number"}},
            "frame_id": {"type": "string"},
            "units": {"const": "m"},
        },
        "required": ["xyz", "frame_id", "units"],
        "additionalProperties": False,
    }
    bundle = {"$schema": "https://json-schema.org/draft/2020-12/schema", "$defs": {"Coordinate": geometry}}
    urn = "urn:sha256:" + hashlib.sha256(canonical(bundle)).hexdigest()
    offline = Registry().with_resource(urn, Resource.from_contents(bundle))
    shape = {
        "type": "object",
        "properties": {
            "counts": {"type": "array", "items": {"type": "integer"}},
            "where": {"$ref": urn + "#/$defs/Coordinate"},
        },
        "required": ["counts", "where"],
        "additionalProperties": False,
    }
    values = {"counts": [1, 2], "where": {"xyz": [0, 1, 2], "frame_id": "table", "units": "m"}}
    valid("pinned embedded schemas", "capability", {**cap, "parameter_schema": shape, "result_schema": shape})
    valid("declared count vector in envelope", "invocation", edit(iv, ["params"], values))
    valid("declared output vector in envelope", "result", edit(base_result, ["outputs"], values))
    check("typed provider payload passes pinned schema", V(shape, registry=offline).is_valid(values))
    check(
        "unframed provider geometry rejected",
        V(shape, registry=offline).is_valid({**values, "where": {"x": 1, "y": 2}}),
        False,
    )
    local = copy.deepcopy(shape)
    local["$defs"] = {"Coordinate": geometry}
    local["properties"]["where"]["$ref"] = "#/$defs/Coordinate"
    check("embedded fragment permitted", V(local).is_valid(values))
    print(
        "PRIOR REGRESSIONS: deadlines/lookup, ledger joins, type gates, mount compatibility, grants and embedded payload schemas passed"
    )
    print(
        "ADDITIONAL CASES:",
        ", ".join(f"{k} {('positive' if pos else 'negative')}: {n}" for (k, pos), n in sorted(counts.items())),
    )
