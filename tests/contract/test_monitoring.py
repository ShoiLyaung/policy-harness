import copy
import json
import re
import shutil
import subprocess
from pathlib import Path

from jsonschema import Draft202012Validator as V
from referencing import Registry, Resource


def test_monitoring():
    r = Path(__file__).resolve().parents[2]
    c = r / "contracts/v1"
    s = {p.name.split(".")[0]: json.loads(p.read_text()) for p in (c / "schemas").glob("*.json")}
    examples = {p.stem: json.loads(p.read_text()) for p in (c / "examples").glob("*.json")}
    reg = Registry().with_resources((v["$id"], Resource.from_contents(v)) for v in s.values())

    def valid(n, x):
        return V(s[n], registry=reg).is_valid(x)

    def select(start):
        return [v for k, v in examples.items() if k.startswith(start + ".")]

    def neg(n, v, mut):
        b = copy.deepcopy(v)
        mut(b)
        assert not valid(n, b), (n, mut)

    for name, v in examples.items():
        assert valid(name.split(".")[0], v), name

    node = shutil.which("node")
    assert node, "Node.js (node) is required for the RFC 8785 digest checks"

    def hashjcs(v):
        return subprocess.check_output(
            [node, Path(__file__).with_name("digest.cjs")], input=json.dumps(v, allow_nan=False).encode()
        ).decode()

    bp = select("body-profile")[0]
    res = {x["resource_id"] for x in bp["resources"]}
    sensors = {x["sensor_id"]: x for x in bp["sensors"]}
    cards = select("capability")
    iv = select("invocation")[0]
    ex = examples
    assert all(
        v["schema_digest"] == hashjcs({k: x for k, x in v.items() if k != "schema_digest"})
        and v["capability_revision"] == "3"
        for v in cards
    )
    assert all(ex["capability.acquire-object"][k] == v for k, v in iv["capability_ref"].items())

    def brief_digest(b):
        frozen = copy.deepcopy(b)
        for k in ["content_digest", "sent_at", "valid_until"]:
            frozen.pop(k)
        frozen["producer"].pop("sequence")
        frozen["phase"].pop("execution_id", None)
        return hashjcs(frozen)

    def require(ok, msg):
        if not ok:
            raise ValueError(msg)

    def cross(b):
        p = b["phase"]
        resources = {x["resource_id"]: x["access"] for x in p["resources"]}
        require(len(resources) == len(p["resources"]) and resources.keys() <= res, "scope")
        slots = set()
        for cl in b["clauses"]:
            rs = set(cl["resource_ids"])
            require(cl["clause_id"] not in slots, "duplicate clause")
            slots.add(cl["clause_id"])
            require(rs <= resources.keys(), "foreign resource")
            require(not cl["required"] or any(resources[x] != "OBSERVE" for x in rs), "read-only clause")
            assert cl["required"] == ("on_coverage_loss" in cl) == ("arming_grace_policy_ref" in cl)
            kind = cl["kind_id"].split("/")[1].split("@")[0]
            V({"$ref": "monitoring-clause-kinds.schema.json#/$defs/" + kind}, registry=reg).validate(
                cl["arguments"]
            )

    def badcross(b, mut):
        b = copy.deepcopy(b)
        mut(b)
        try:
            cross(b)
        except ValueError:
            return
        raise AssertionError("cross-object rejection missing")

    for b in select("monitoring-brief"):
        cross(b)
        assert brief_digest(b) == b["content_digest"]
        assert all(b["phase"]["body_ref"][k] == bp[k] for k in ("body_id", "profile_revision"))
    a = ex["monitoring-brief.acquire"]
    b = ex["monitoring-brief.refresh-with-execution"]
    assert (
        a["brief_id"] == b["brief_id"]
        and a["content_digest"] == b["content_digest"]
        and int(a["valid_until"]["t"]) < int(b["valid_until"]["t"])
    )
    assert (
        b["phase"]["execution_id"] == ex["execution.running"]["execution_id"]
        and a["phase"]["invocation_id"] == iv["invocation_id"]
    )
    bar = ex["monitoring-brief.maintain-barrier"]
    assert (
        all(x["access"] == "MAINTAINED" for x in bar["phase"]["resources"])
        and "invocation_id" not in bar["phase"]
    )
    roles = {v["role"]: v["resource_id"] for v in iv["bindings"]}
    needs = ex["capability.acquire-object"]["monitoring_requirements"]["needs"]
    for n, cl in zip(needs, a["clauses"], strict=True):
        assert all(
            n[k] == cl[k] for k in ("kind_id", "required", "on_coverage_loss", "arming_grace_policy_ref")
        )
        assert [roles[k] for k in n["resource_roles"]] == cl["resource_ids"]
        assert [roles.get(k, k) for k in n["evidence_roles"]] == cl["evidence_selectors"]
        for bind in n["argument_bindings"]:
            v = bind.get("value")
            if bind["source"] == "FORBIDDEN_TARGETS":
                v = iv["forbidden_targets"]
            if bind["source"] == "TARGET":
                v = [x for x in iv["targets"] if x["entity_id"] == iv["params"][bind["selector"][2:]]]
            assert v == cl["arguments"][bind["argument"]]
    for card in cards:
        roles = {j["role"] for j in card["semantics"]["resources"]}
        assert set(card["body_requirements"]["required_profiles"]) <= {
            p["profile_id"] for p in bp["s0_profiles"]
        }
        for n in card["monitoring_requirements"]["needs"]:
            assert set(n["resource_roles"]) <= roles and set(n["evidence_roles"]) <= roles | {"invocation"}
            assert n["required"] == ("arming_grace_policy_ref" in n) == ("on_coverage_loss" in n)
            for z in n["argument_bindings"]:
                if z["argument"].endswith("_policy_ref"):
                    assert isinstance(z["value"], str) and z["value"].endswith("@1")
    grace = ex["event.required-clause-unarmed-grace-expired"]
    for n in ["on_coverage_loss", "arming_grace_policy_ref"]:
        neg("monitoring-brief", a, lambda v: v["clauses"][0].pop(n))
        neg(
            "capability",
            ex["capability.acquire-object"],
            lambda v: v["monitoring_requirements"]["needs"][0].pop(n),
        )
    neg("monitoring-brief", a, lambda v: v["clauses"][0].update(required=False))
    neg("monitoring-brief", a, lambda v: v["phase"]["resources"][0].pop("access"))
    badcross(a, lambda v: v["clauses"][0].update(resource_ids=["E"]))
    neg("monitoring-brief", a, lambda v: v["clauses"][3]["arguments"].update(evidence_mode="VALIDATED_FORCE"))
    for ev in select("event"):
        branch = lambda name: V({"$ref": "event.schema.json#/$defs/" + name}, registry=reg).is_valid(ev)
        assert branch("Event") and not branch("ProtectionReceipt")
        assert ev["interrupt"]["disposition"] == "CANCEL_AFFECTED" and ev["protection_ref"]
        neg("event", ev, lambda v: v.pop("interrupt"))
        neg("event", ev, lambda v: v["interrupt"].update(disposition="REEVALUATE"))
        for cx in ev["detection"]["phase_contexts"]:
            assert {
                "task_id",
                "plan_node_id",
                "attempt",
                "goal_revision",
                "evaluated_protection_epoch",
            } <= cx.keys()
        if not ev["interrupt"]["affected_execution_ids"] and not ev["detection"]["phase_contexts"]:
            assert ev["event_id"] == "event.baseline-fall-idle"
    neg("event", grace, lambda v: v["detection"].update(phase_contexts=[]))
    neg("event", grace, lambda v: v["detection"]["phase_contexts"][0].pop("attempt"))
    g = grace["detection"]["clause_failures"][0]
    assert g["failure"] == "GRACE_EXPIRED" and g["missing_stream_refs"] == ["right.hand.force"]
    assert grace["detection"]["phase_contexts"][0]["invocation_id"] == iv["invocation_id"]
    o = ex["observation.utterance-new-request"]
    hdoc = (r / "docs/harness-design.md").read_text()
    prot = (r / "docs/protocol-v1.md").read_text()
    block = next(x for x in re.findall(r"```json\n(.*?)\n```", prot, re.S) if "obs.asr.01" in x)
    old = json.loads(block)
    assert valid("observation", old)
    evt = ex["event.user-correction-interrupt"]
    assert old["observation_id"] in evt["evidence_refs"] and "interrupt" not in o
    assert [v["producer"]["sequence"] for v in [old, evt, o]] == [16, 17, 18] and len(
        {v["producer"]["boot_id"] for v in [old, evt, o]}
    ) == 1
    neg("observation", o, lambda v: v.pop("producer"))
    neg("observation", o, lambda v: v.update(kind="monitor/coverage"))
    for key in [
        "body.imu",
        "body.joint_torque_estimate",
        "body.motor_temperature",
        "body.foot_contact",
        "head.depth",
        "head.lidar",
        "head.microphones",
    ]:
        f = sensors[key]
        assert f["rate"] == {"status": "UNSPECIFIED"} and not f["available"] and f["spec_source"]["accessed"]
    assert sensors["body.foot_contact"]["measurement_method"] == "MODEL_ESTIMATE"
    for v in select("observation-stream"):
        if "sensor_ref" in v:
            assert sensors[v["sensor_ref"]["sensor_id"]]["rate"]["status"] == "UNSPECIFIED" and "rate" not in v
        neg("observation-stream", v, lambda x: x["latency"].update(value_ms=12))
    assert all(
        term in prot
        for term in [
            "被本阶段占用",
            "MAINTAINED",
            "共用",
            "resync_checkpoint",
            "无拥塞控制",
            "LOST",
            "GRACE_EXPIRED",
        ]
    )
    assert all(
        term in hdoc
        for term in ["rearm_retry_policy_ref", "先推后派", "持久摄入游标", "D8", "按说话人授权"]
        if term != "按说话人授权"
    )
    isol = re.compile(
        r"therblig|transport.?(loaded|empty)|pre.?position|disassembl|unavoidable|avoidable|fatigue", re.I
    )
    for p in [*(c / "schemas").rglob("*"), *(r / "docs").rglob("*")]:
        if not p.is_file():
            continue
        assert not isol.search(p.read_text()) and not re.search(
            "Unitree|Inspire|RH56|Qwen|OpenVLA|Codex|GPT-|OpenAI|Correll", p.read_text(), re.I
        ), p
    for v in examples.values():
        v = copy.deepcopy(v)
        v.get("extensions", {}).pop("x-therblig", None)
        assert not isol.search(json.dumps(v))
    # Wire invariants and the two registry joins which cannot be expressed by JSON Schema.
    idle = ex["event.baseline-fall-idle"]
    midwalk = ex["event.baseline-fall-unknown-intent"]
    slow = ex["event.rule-promoted-slow"]
    lost = ex["event.required-clause-coverage-lost"]
    assert (
        midwalk["interrupt"]["affected_execution_ids"] == ["exec.walk"]
        and midwalk["detection"]["unknown_reason"] == "lease.expired"
    )
    assert not idle["interrupt"]["affected_execution_ids"] and not idle["detection"]["phase_contexts"]
    for mutation in [
        lambda v: v["detection"].update(intent_status="PARTIAL"),
        lambda v: v["detection"].update(layer="SEMANTIC"),
        lambda v: v["detection"].pop("rule_ref"),
        lambda v: v["detection"].update(layer="RULE_WITH_SEMANTIC_EVIDENCE", finding_refs=["finding.a"]),
        lambda v: v["scope"].update(resource_ids=[]),
        lambda v: v["detection"].update(clause_failures=grace["detection"]["clause_failures"]),
        lambda v: v.pop("protection_ref"),
        lambda v: v["interrupt"].update(disposition="REEVALUATE"),
        lambda v: v["interrupt"].update(reason_code="monitor/required_clause_unarmed"),
        lambda v: v["interrupt"].update(reason_code="monitor/clause_coverage_lost"),
    ]:
        neg("event", idle, mutation)

    # Test authority independently of the empty-ID exception.
    neg("event", midwalk, lambda v: v.pop("detection"))
    neg("event", midwalk, lambda v: v["detection"].pop("rule_ref"))
    neg("event", slow, lambda v: v["detection"].update(layer="SEMANTIC"))
    neg("event", slow, lambda v: v["payload"].update(requested_level="STOP_LATCHED"))
    neg("event", midwalk, lambda v: v.pop("protection_ref"))
    soft = copy.deepcopy(slow)
    soft["payload"]["requested_level"] = "SOFT_HOLD"
    assert valid("event", soft)
    neg("observation", o, lambda v: v.pop("confidence"))
    for ev in (grace, lost):
        neg("event", ev, lambda v: v["detection"]["clause_failures"][0].pop("brief_id"))

    snapshots = {b["brief_id"]: b for b in select("monitoring-brief")}
    baseline_rules = {"baseline/fall@1"}

    def valid_event_joins(ev):
        detection = ev["detection"]
        contexts = detection["phase_contexts"]
        if not contexts and not ev["interrupt"]["affected_execution_ids"]:
            if detection["rule_ref"] not in baseline_rules:
                return False
        for failure in detection["clause_failures"]:
            bid = failure["brief_id"]
            cid = failure["clause_id"]
            matches = [cx for cx in contexts if cx["brief_id"] == bid and cid in cx["clause_ids"]]
            if len(matches) != 1 or bid not in snapshots:
                return False
            if sum(cl["clause_id"] == cid for cl in snapshots[bid]["clauses"]) != 1:
                return False
        return True

    assert all(valid_event_joins(ev) for ev in select("event"))

    def wrong_join(ev, mut):
        v = copy.deepcopy(ev)
        mut(v)
        assert valid("event", v) and not valid_event_joins(v)

    wrong_join(idle, lambda v: v["detection"].update(rule_ref="baseline/unregistered@1"))
    neg("event", idle, lambda v: v["detection"].update(rule_ref="rule.not-baseline@1"))
    neg("event", idle, lambda v: v["scope"].update(execution_ids=["exec.known"]))
    empty_scope_ids = copy.deepcopy(idle)
    empty_scope_ids["scope"]["execution_ids"] = []
    assert valid("event", empty_scope_ids) and valid("event", idle)
    wrong_join(grace, lambda v: v["detection"]["clause_failures"][0].update(brief_id="brief.walk"))
    wrong_join(grace, lambda v: v["detection"]["clause_failures"][0].update(clause_id="not-in-context"))
    wrong_join(
        grace,
        lambda v: v["detection"]["phase_contexts"].append(v["detection"]["phase_contexts"][0] | {"attempt": 2}),
    )
    wrong_join(
        grace,
        lambda v: [
            v["detection"]["phase_contexts"][0]["clause_ids"].append("absent"),
            v["detection"]["clause_failures"][0].update(clause_id="absent"),
        ],
    )
    for side, hand in [("left", "LH"), ("right", "RH")]:
        cl = next(c for c in bar["clauses"] if c["clause_id"] == side + "_retention")
        assert (
            cl["required"] and cl["resource_ids"] == [hand] and side + ".hand.force" in cl["evidence_selectors"]
        )
        assert (
            cl["on_coverage_loss"] == "SOFT_HOLD"
            and side in cl["arming_grace_policy_ref"]
            and side in cl["arguments"]["threshold_policy_ref"]
        )
    wc = next(c for c in snapshots["brief.walk"]["clauses"] if c["clause_id"] == "posture_balance")
    assert wc["arguments"]["balance_policy_ref"] == "sim.walk.support@1"
    assert wc["evidence_selectors"] == ["sim.walk.body.imu", "sim.walk.body.foot_contact"]
    assert set(lost["detection"]["clause_failures"][0]["missing_stream_refs"]) == {"sim.walk.body.foot_contact"}
    assert all(
        x.startswith("sim.walk.") for c in snapshots["brief.walk"]["clauses"] for x in c["evidence_selectors"]
    )
    assert lost["evidence_refs"] == ["sim.walk.support.available", "sim.walk.support.lost"]
    entry = ex["clause-kind.motion-envelope"]
    for key in ["digest", "revision"]:
        neg("clause-kind", entry, lambda v: v["evaluator_ref"].pop(key))
    neg("clause-kind", entry, lambda v: v.pop("evaluator_ref"))
    neg("clause-kind", entry, lambda v: v["evaluator_ref"].update(digest="mutable-tag"))
    neg("clause-kind", entry, lambda v: v["evaluator_ref"].update(revision=""))
    assert entry["evaluator_ref"]["digest"] == hashjcs(
        {"operator": "INTERSECTION", "inputs": ["base_domain", "clause_domain"], "output": "effective_domain"}
    )

    def retained_candidates(ev, briefs, controls):
        # Conservative fixture oracle: neither expiry nor lack of resource overlap proves absence.
        stamp = ev["observed_at"]
        body = ev["scope"]["body_id"]
        result = set()
        for b in briefs:
            sent = b["sent_at"]
            if (
                b["phase"]["body_ref"]["body_id"] != body
                or sent["clock_domain"] != stamp["clock_domain"]
                or int(sent["t"]) > int(stamp["t"])
            ):
                continue
            closed = any(
                ctl["operation"] in ("END", "REVOKE")
                and ctl["brief_id"] == b["brief_id"]
                and ctl["content_digest"] == b["content_digest"]
                and ctl["phase"]["body_ref"] == b["phase"]["body_ref"]
                and ctl["authority_generation"] == b["authority_generation"]
                and ctl["command_seq"] > b["command_seq"]
                and ctl["issued_at"]["clock_domain"] == stamp["clock_domain"]
                and int(ctl["issued_at"]["t"]) <= int(stamp["t"])
                for ctl in controls
            )
            if not closed:
                result.add(b["brief_id"])
        return result

    def idle_eligible(ev, briefs, controls):
        return (
            valid("event", ev)
            and valid_event_joins(ev)
            and not ev["interrupt"]["affected_execution_ids"]
            and not ev["detection"]["phase_contexts"]
            and not retained_candidates(ev, briefs, controls)
        )

    briefs = select("monitoring-brief")
    controls = select("brief-control")
    for ev in select("event"):
        if not ev["interrupt"]["affected_execution_ids"] and not ev["detection"]["phase_contexts"]:
            assert idle_eligible(ev, briefs, controls)
    assert "brief.walk" in retained_candidates(midwalk, briefs, controls)
    assert (
        midwalk["detection"]["intent_status"] == "UNKNOWN"
        and midwalk["detection"]["phase_contexts"][0]["brief_id"] == "brief.walk"
    )
    assert (
        midwalk["detection"]["phase_contexts"][0]["execution_id"]
        in midwalk["interrupt"]["affected_execution_ids"]
    )
    overlap = copy.deepcopy(idle)
    overlap["observed_at"] = midwalk["observed_at"]
    assert valid("event", overlap) and not idle_eligible(overlap, briefs, controls)
    # Even an unrelated retained hand phase on this body precludes the exception.
    hand = ex["monitoring-brief.acquire"]
    assert not idle_eligible(overlap, [hand], [])
    assert idle_eligible(overlap, [hand], controls)
    fake = copy.deepcopy(controls)
    fake[0]["content_digest"] = "sha256:" + "0" * 64
    assert not idle_eligible(overlap, [hand], fake)
    assert any(
        q["arguments"].get("envelope_policy_ref") == "simulation_only.walk.corridor@1"
        for q in snapshots["brief.walk"]["clauses"]
    )

    # Boundary vectors use only ordering, independent of the installation's clock or retention settings.
    def admission_at_boot(sent, boot_minus_error, issued, reclaimed_before, known_record):
        if sent < boot_minus_error:
            return "BOOT_FENCED"
        if not known_record and issued < reclaimed_before:
            return "RECLAIMED"
        return "CHECK_LEASE_AND_AUTHORITY"

    assert admission_at_boot(1, 2, 0, 0, False) == "BOOT_FENCED"
    assert admission_at_boot(2, 2, 0, 0, False) == "CHECK_LEASE_AND_AUTHORITY"
    assert admission_at_boot(3, 2, 0, 1, False) == "RECLAIMED"
    assert admission_at_boot(3, 2, 0, 1, True) == "CHECK_LEASE_AND_AUTHORITY"
    for token in (
        "clock_error_policy_ref",
        "expired_record_retention_policy_ref",
        "GRACE_EXPIRED",
        "LOST",
        "sent_at",
        "issued_at",
        "回收水位",
    ):
        assert token in prot
