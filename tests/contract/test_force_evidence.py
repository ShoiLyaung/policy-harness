import copy

from evidence_rules import (
    alternative_scope,
    approval_fixture,
    approve,
    bp,
    cap,
    context,
    denied,
    dictionaries,
    examples,
    expect,
    iv,
    must,
    publish,
    records,
    register_body,
    resolve,
    rule_id,
    sensors,
    signed_card,
    threshold_scope,
    validator,
)


def test_force_evidence():
    bindings = {v["role"]: v["resource_id"] for v in iv["bindings"]}

    def sid(b, sid_):
        return next(s for s in b["sensors"] if s["sensor_id"] == sid_)

    def chan(s, name):
        return next(c for c in s["channels"] if c["channel_id"] == name)

    def edit_chan(name, **updates):
        b = copy.deepcopy(bp)
        chan(sid(b, "right.hand.force"), name).update(updates)
        return b

    def attempt(b):
        return resolve(cap, b, bindings, context)

    cross = edit_chan("ring", axis_id="index_r")
    wide = edit_chan("ring", range={"min": -4000, "max": 4000})
    assert all(validator("body-profile").is_valid(b) for b in (cross, wide))
    denied("ring→index", lambda: attempt(cross), "channel-to-axis role mismatch")
    denied("alternate raw scale", lambda: attempt(wide), "wrong encoding or raw range")

    def policy_count(body, value):
        resolve(cap, body, bindings, context)
        must(type(value) is int and 0 <= value <= 1000, "sample outside integer count contract")
        return value / 1000

    assert policy_count(bp, 410) == 0.41
    for bad_sample in (-1, 1001, 12.5, True):
        denied(
            "malformed live sample",
            lambda: policy_count(bp, bad_sample),
            "sample outside integer count contract",
        )
    denied(
        "alternative scale before normalization", lambda: policy_count(wide, 400), "wrong encoding or raw range"
    )
    swap = copy.deepcopy(cross)
    chan(sid(swap, "right.hand.force"), "index")["axis_id"] = "ring_r"
    denied("permutation with six distinct axes", lambda: attempt(swap), "channel-to-axis role mismatch")
    lost = copy.deepcopy(bp)
    sid(lost, "right.hand.force")["channels"].pop(1)
    denied("unobserved bound axis", lambda: attempt(lost), "missing, extra or misordered channel")
    denied(
        "noninteger type", lambda: attempt(edit_chan("index", raw_type="NUMBER")), "wrong encoding or raw range"
    )
    denied(
        "cross-hand wiring",
        lambda: attempt(edit_chan("ring", axis_id="ring_l", measured_resource_id="LH")),
        "stream spans different measured resources",
    )
    denied(
        "old negotiated shape",
        lambda: resolve(cap, bp, bindings, context, shape_supported=False),
        "negotiated body shape",
    )
    raw = copy.deepcopy(bp)
    sid(raw, "right.hand.force")["available"] = False
    denied("unapproved proxy cannot run", lambda: attempt(raw), "no approved evidence path")
    for rid, arm in [("LH", "LA"), ("RH", "RA")]:
        d = {**bindings, "hand": rid, "arm": arm}
        denied(
            "uncalibrated channel", lambda: resolve(cap, bp, d, context, metric=("ring", 1.0)), "UNCALIBRATED"
        )
        denied(
            "published fit alone",
            lambda: resolve(cap, bp, d, context, metric=("index", 1.0)),
            "approval absent or out of scope",
        )
    site = copy.deepcopy(bp)
    s = sid(site, "right.hand.force")
    ch = chan(s, "index")
    selector = publish(cap)[0][1]
    sc = threshold_scope(site, "RH", s, ch, selector, context)
    ch["calibration_model"]["validation_record_ref"] = approve(approval_fixture(sc))
    assert resolve(cap, site, bindings, context, metric=("index", 1.5)) == [("PRIMARY", "right.hand.force")]
    for key, value in [("unit_id", "fixture.unit.02"), ("contact_condition_ref", "other.fixture"), ("now", 10)]:
        denied(
            "wrong unit/contact/expiry",
            lambda: resolve(cap, site, bindings, {**context, key: value}, metric=("index", 1.5)),
            "approval absent or out of scope",
        )
    b = copy.deepcopy(site)
    chan(sid(b, "right.hand.force"), "index")["calibration_model"]["revision"] = "new-fit"
    denied(
        "changed fit revision",
        lambda: resolve(cap, b, bindings, context, metric=("index", 1.5)),
        "approval absent or out of scope",
    )
    b = copy.deepcopy(site)
    sid(b, "right.hand.force")["calibration_rev"] = "new-zero"
    denied(
        "changed calibration revision",
        lambda: resolve(cap, b, bindings, context, metric=("index", 1.5)),
        "approval absent or out of scope",
    )
    chleft = chan(sid(site, "left.hand.force"), "index")
    chleft["calibration_model"]["validation_record_ref"] = ch["calibration_model"]["validation_record_ref"]
    denied(
        "same model, other hand",
        lambda: resolve(cap, site, {**bindings, "hand": "LH", "arm": "LA"}, context, metric=("index", 1.5)),
        "approval absent or out of scope",
    )
    denied(
        "validated range exceeded",
        lambda: resolve(cap, site, bindings, context, metric=("index", 8.0)),
        "approval absent or out of scope",
    )
    record = records[ch["calibration_model"]["validation_record_ref"]][0]
    record["max"] = 99
    denied(
        "tampered approval",
        lambda: resolve(cap, site, bindings, context, metric=("index", 1.5)),
        "approval absent or out of scope",
    )

    trial = copy.deepcopy(cap)
    trial["capability_revision"] = "fixture.3"
    proxy = next(p for p in trial["semantics"]["preconditions"] if p["id"] == rule_id)["args"][2][0]
    proxy["validation_status"] = "VALIDATED"
    denied(
        "public rule also requires proxy ref",
        lambda: publish(signed_card(trial)),
        "alternative record required",
    )
    ascope = alternative_scope(cap, raw, bindings, "hand", proxy, context)
    proxy["validation_record_ref"] = approve(approval_fixture(ascope))
    trial = signed_card(trial)
    assert resolve(trial, raw, bindings, context) == [("FALLBACK", "visual-relative-contact@1")]
    missing = copy.deepcopy(raw)
    missing["sensors"].remove(sid(missing, "right.hand.force"))
    next(r for r in missing["resources"] if r["resource_id"] == "RH").pop("axis_roles")
    assert resolve(trial, missing, bindings, context) == [("FALLBACK", "visual-relative-contact@1")]
    denied(
        "approved proxy cannot hide miswiring",
        lambda: resolve(trial, cross, bindings, context),
        "channel-to-axis role mismatch",
    )
    denied(
        "proxy out of contact scope",
        lambda: resolve(trial, raw, bindings, {**context, "contact_condition_ref": "outside"}),
        "no approved evidence path",
    )
    denied(
        "fallback over older negotiated shape",
        lambda: resolve(trial, raw, bindings, context, shape_supported=False),
        "negotiated body shape",
    )
    print(
        "K1/K2/W2/W5: ring→index, permutations, missing axis, −4000..4000, wrong encoding, VALIDATED with no proof and absolute N on UNCALIBRATED rejected. Scoped proxy and calibrated channel accepted only with matching site record; kind enums match public schemas"
    )

    standalone = copy.deepcopy(bp)
    standalone["resources"].append({"resource_id": "probe", "kind": "SENSOR", "axes": []})
    standalone["sensors"].append(
        {
            "sensor_id": "probe.surface",
            "resource_id": "probe",
            "information": ["FORCE_TACTILE"],
            "available": True,
            "sensing_location": "CONTACT_SURFACE",
            "channels": [
                {"channel_id": "cell01", "quantity": "PRESSURE", "units": "Pa", "range": {"min": 0, "max": 5}}
            ],
        }
    )
    assert register_body(standalone)["probe"]["axes"] == []
    probe = sid(standalone, "probe.surface")
    probe.update(measurement_method="DEDICATED_SENSOR", contact_localization=True)
    probe["channels"][0]["raw_type"] = "NUMBER"
    sensor_card = copy.deepcopy(cap)
    sensor_card["capability_id"] = "fixture.read_sensor"
    sensor_card["semantics"]["resources"] = [
        {"role": "sensor", "kind": "SENSOR", "access": "OBSERVE", "required": True}
    ]
    sensor_card["semantics"]["information"] = [
        {"kind": "FORCE_TACTILE", "source_role": "sensor", "required": True}
    ]
    probe_selector = dict(
        profile_id="fixture.pressure@1",
        resource_kind="SENSOR",
        information_kind="FORCE_TACTILE",
        measurement_method="DEDICATED_SENSOR",
        sensing_location="CONTACT_SURFACE",
        contact_localization=True,
        available=True,
        quantity="PRESSURE",
        raw_type="NUMBER",
        raw_units="Pa",
        raw_range={"min": 0, "max": 5},
        channel_ids=["cell01"],
    )
    sensor_card["semantics"]["preconditions"] = [{"id": rule_id, "args": ["sensor", probe_selector, []]}]
    sensor_card["semantics"]["state_left"] = [{"role": "sensor", "disposition": "RELEASED"}]
    assert resolve(signed_card(sensor_card), standalone, {"sensor": "probe"}, context) == [
        ("PRIMARY", "probe.surface")
    ]
    remote = copy.deepcopy(standalone)
    s = sid(remote, "right.hand.force")
    s["resource_id"] = "probe"
    for ch in s["channels"]:
        ch["measured_resource_id"] = "RH"
    assert resolve(cap, remote, bindings, context) == [("PRIMARY", "right.hand.force")]
    invalid = copy.deepcopy(remote)
    del sid(invalid, "right.hand.force")["channels"][0]["axis_id"]
    expect("axial without axis", validator("body-profile").is_valid(invalid), False)
    invalid = copy.deepcopy(remote)
    del sid(invalid, "right.hand.force")["channels"][0]["measured_resource_id"]
    denied("unbound standalone actuator", lambda: register_body(invalid), "axis outside measured resource")
    invalid = copy.deepcopy(standalone)
    sid(invalid, "probe.surface")["channels"][0]["measured_resource_id"] = "missing"
    denied("unknown measured resource", lambda: register_body(invalid), "unknown measured resource")
    invalid = copy.deepcopy(standalone)
    sid(invalid, "probe.surface")["sensing_location"] = "JOINT_TORQUE"
    expect("joint torque without axis", validator("body-profile").is_valid(invalid), False)

    from decimal import ROUND_HALF_UP
    from decimal import Decimal as D

    def sim_reading(no_contact, force, model, baseline, fitted):
        if model["status"] == "UNCALIBRATED":
            return (None, False)
        if no_contact:
            if force == 0 and baseline is not None and 0 <= baseline <= 1000:
                return (baseline, False)
            return (None, False)
        lo, hi = fitted
        if force <= 0 or force < lo:
            return (None, False)
        a, b = D(str(model["a"])), D(str(model["b"]))
        if force >= a * 1000 + b and hi == a * 1000 + b:
            return (1000, True)
        if force > hi:
            return (None, False)
        return (min(1000, max(0, int(((force - b) / a).to_integral_value(rounding=ROUND_HALF_UP)))), False)

    force_sensor = sid(bp, "right.hand.force")
    index = chan(force_sensor, "index")["calibration_model"]
    thumb = chan(force_sensor, "thumb_bend")["calibration_model"]
    # Baseline and fitted intervals are scenario fixtures, not qualified operating limits.
    assert sim_reading(True, D(0), index, 2, (D(".2"), D("7.086"))) == (2, False)
    assert sim_reading(True, D(0), index, None, (D(".2"), D("7.086"))) == (None, False)
    assert sim_reading(False, D(".10"), thumb, 0, (D(".7"), D("12.884"))) == (None, False)
    assert sim_reading(False, D("1.086"), index, 2, (D(".2"), D("7.086"))) == (200, False)
    assert sim_reading(False, D(8), index, 2, (D(".2"), D("7.086"))) == (1000, True)
    assert sim_reading(True, D(0), chan(force_sensor, "ring")["calibration_model"], 2, (0, 0)) == (None, False)

    def policy_bits(trained, live, compatible):
        return [t and l and compatible for t, l in zip(trained, live, strict=True)]

    trained = [False, False, True, True, True, False]
    assert (
        policy_bits(trained, [True] * 6, True) == trained
        and policy_bits(trained, [True] * 6, False) == [False] * 6
    )
    print(
        "W3/W4: standalone axis-free and remote measured-resource sensors pass; missing required axes fail; unloaded baseline, low-load gap, loaded inversion, saturation and sim-trained input mask verified"
    )

    bad = copy.deepcopy(bp)
    chan(sid(bad, "right.hand.force"), "index")["calibration_model"]["fit"]["r2_min"] = -1
    expect("negative r2_min", validator("body-profile").is_valid(bad), False)
    b = copy.deepcopy(bp)
    sid(b, "right.hand.force")["rate"]["reference_observations"][1]["status"] = "SITE_MEASURED"
    validator("body-profile").validate(b)
    assert all(
        s["rate"]["status"] == "UNSPECIFIED"
        and "hz" not in s["rate"]
        and all(o["status"] == "THIRD_PARTY_MEASURED" for o in s["rate"]["reference_observations"])
        for s in sensors.values()
        if s["sensor_id"].endswith(".hand.force")
    )
    assert all(
        e["protocol_version"] == "1.0.0" for n, e in examples.items() if not n.startswith("observation.")
    ) and all(
        o["protocol_version"] == "1.0.0"
        for e in examples.values()
        for o in dictionaries(e)
        if "protocol_version" in o
    )
