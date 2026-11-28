import copy
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema_specifications import REGISTRY as META
from referencing import Registry, Resource


def test_sensor_boundaries():
    contracts = Path(__file__).resolve().parents[2] / "contracts/v1"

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
    bp = examples["body-profile.g1-inspire"]
    resources = {r["resource_id"]: r for r in bp["resources"]}
    sensors = {r["sensor_id"]: r for r in bp["sensors"]}
    assert len(resources) == len(bp["resources"]) and len(sensors) == len(bp["sensors"])
    channel_names = "little ring middle index thumb_bend thumb_rotate".split()
    hands = {"right": "RH", "left": "LH"}

    def consistent_channels(sensor):
        allowed = resources[sensor["resource_id"]]["axes"]
        channels = sensor.get("channels", [])
        return len(set(c["channel_id"] for c in channels)) == len(channels) and all(
            c["axis_id"] in allowed and c["range"]["min"] <= c["range"]["max"] for c in channels
        )

    assert all(consistent_channels(s) for s in sensors.values())

    from decimal import ROUND_HALF_UP, Decimal

    D = Decimal
    published = {
        "index": ("0.0075", "-0.414", "0.987", "7.1"),
        "middle": ("0.0065", "0.018", "0.986", "6.5"),
        "thumb_bend": ("0.0125", "0.384", "0.993", "12.9"),
    }
    uncalibrated = {"little", "ring", "thumb_rotate"}
    faq = "https://www.inspire-robots.com/support/FAQ/dexterous%20hands/"
    article = "https://www.inspire-robots.com/news/industry%20news/2024-12-27/247.html"
    paper = "https://arxiv.org/html/2603.08988v1#S2"

    def dnum(v):
        return D(str(v))

    def fc(side):
        return sensors[side + ".hand.force"]

    def inverse_index(target, model):
        raw = ((target - dnum(model["b"])) / dnum(model["a"])).to_integral_value(rounding=ROUND_HALF_UP)
        return max(0, min(1000, int(raw)))

    for side, rid in hands.items():
        f = fc(side)
        cur = sensors[side + ".hand.current"]
        ta = sensors[side + ".hand.tactile"]
        assert f["available"] and f["information"] == ["FORCE_TACTILE"] and f["resource_id"] == rid
        assert (f["measurement_method"], f["sensing_location"], f["contact_localization"]) == (
            "DEDICATED_SENSOR",
            "ACTUATOR_AXIAL",
            False,
        )
        assert (
            f["calibration_rev"]
            and f["calibration"]["required"]
            and f["calibration"]["procedure_ref"] == "GESTURE_FORCE_CLB"
        )
        assert set(f["calibration"]["preconditions"]) == {"hand_unloaded", "no_finger_contact"}
        assert (
            "未读" in f["spec_source"]["access_note"]
            and f["spec_source"]["accessed"]
            and "PRJ-02-TS-U-001" in f["spec_source"]["document"]
        )
        notes = {n["code"]: n for n in f["caveats"]}
        assert notes["sensor_mount"]["source"] == faq and "尾端" in notes["sensor_mount"]["detail"]
        assert (
            notes["sensing_method"]["source"] == article and "力传感器方案" in notes["sensing_method"]["detail"]
        )
        assert "g" in notes["manual_convention"]["detail"] and "不可靠" in notes["manual_convention"]["detail"]
        assert (
            "未经" in notes["manual_convention"]["detail"] and "0.5 N" in notes["manual_convention"]["detail"]
        )
        assert notes["per_channel_scale"]["source"] == paper and notes["closing_overshoot"]["source"] == paper
        assert [c["channel_id"] for c in f["channels"]] == channel_names
        assert [c["axis_id"] for c in f["channels"]] == resources[rid]["axes"]
        for c in f["channels"]:
            assert c["units"] == "count" and c["quantity"] == "FORCE" and c["range"] == {"min": 0, "max": 1000}
            name = c["channel_id"]
            model = c["calibration_model"]
            assert all("frame_id" not in node for node in dictionaries(model))
            assert "resolution" not in c  # only a caveated vendor claim in this fixture
            if name in uncalibrated:
                assert model == {"status": "UNCALIBRATED"}
                continue
            a, b, r2, maximum = map(D, published[name])
            assert dnum(model["a"]) == a and dnum(model["b"]) == b
            assert model["kind"] == "LINEAR" and model["output_units"] == "N" and model["revision"]
            assert model["status"] == "THIRD_PARTY_MEASURED" and model["source"] == paper
            assert model["fit"]["instrument"] == "Shimpo FGV-10XY" and D(".98") == dnum(
                model["fit"]["r2_min"]
            ) < r2 == dnum(model["fit"]["r2"])
            endpoint = a * 1000 + b
            assert endpoint.quantize(D(".1"), rounding=ROUND_HALF_UP) == maximum
            for raw_count in (0, 1, 25, 412, 999, 1000):
                sim = inverse_index(a * raw_count + b, model)
                assert sim == raw_count and sim / 1000 == raw_count / 1000
            assert inverse_index(endpoint + D("0.9"), model) == 1000 and inverse_index(b - D("0.9"), model) == 0
        ref = f["rate"]
        assert ref["status"] == "UNSPECIFIED" and "hz" not in ref
        timing = {o["kind"]: o for o in ref["reference_observations"]}
        assert len(timing) == len(ref["reference_observations"]) == 2
        for k, val, unit in [("LOOP_RATE", 163, "Hz"), ("COMMAND_TO_FIRST_READING", 66, "ms")]:
            o = timing[k]
            assert (o["value"], o["units"], o["status"], o["source"]) == (
                val,
                unit,
                "THIRD_PARTY_MEASURED",
                paper,
            )
            assert "Correll" in o["context"]
        assert timing["COMMAND_TO_FIRST_READING"]["approximate"] is True
        assert (
            cur["available"]
            and cur["resource_id"] == rid
            and cur["measurement_method"] == "ACTUATOR_CURRENT_PROXY"
        )
        assert [c["channel_id"] for c in cur["channels"]] == channel_names and [
            c["axis_id"] for c in cur["channels"]
        ] == resources[rid]["axes"]
        assert cur["information"] == ["PROPRIOCEPTION"] and all(
            c["quantity"] == "CURRENT" and c["units"] == "mA" and c["range"] == {"min": 0, "max": 1000}
            for c in cur["channels"]
        )
        for sensor in (f, cur):
            for c in sensor["channels"]:
                for field in ("resolution", "calibration_model", "calibration"):
                    assert all("frame_id" not in v for v in dictionaries(c.get(field, {})))
            assert all("frame_id" not in node for node in dictionaries(sensor.get("calibration", {})))
        assert cur["rate"] == {"status": "UNSPECIFIED"}
        assert not ta["available"] and "RH56DFTP" in ta["spec_source"]["document"]
        assert ta["spec_source"]["version"] == "V1.0.0" and "未读" in ta["spec_source"]["access_note"]
    print(
        "C1/C2: both hands have 6 raw dimensionless axial load channels, 6 independent mA channels and no surface array; 3 fits/3 uncalibrated per hand; manufacturer FAQ/article and Shimpo sources present"
    )
    print(
        "CALIBRATION: all 6 referenced fits have exact a, b, R²; per-finger full scale 7.1 / 6.5 / 12.9 N; forward/inverse normalization round trips and end clipping pass"
    )
    print(
        "C3: both refresh rates UNSPECIFIED with no hz; only labeled third-party read/write and approximate command-to-reading observations"
    )
    schema_cases = 0

    def schema_case(update, valid):
        nonlocal schema_cases
        changed = copy.deepcopy(bp)
        s = next(s for s in changed["sensors"] if s["sensor_id"] == "left.hand.force")
        update(s)
        assert validator("body-profile").is_valid(changed) == valid
        schema_cases += 1

    def model_edit(key, val):
        return lambda s: s["channels"][3]["calibration_model"].update({key: val})

    for key, value in [
        ("a", 0),
        ("source", "not a uri"),
        ("kind", "INVALID"),
        ("status", "UNCALIBRATED"),
        ("frame_id", "wrong"),
    ]:
        schema_case(model_edit(key, value), False)
    schema_case(lambda s: s["channels"][3]["calibration_model"]["fit"].update(frame_id="wrong"), False)
    schema_case(lambda s: s["channels"][3]["calibration_model"]["fit"].update(r2=1.2), False)
    schema_case(lambda s: s["channels"][3]["calibration_model"].pop("revision"), False)
    schema_case(lambda s: s["channels"][3]["calibration_model"].pop("b"), False)
    schema_case(lambda s: s["channels"][0]["calibration_model"].update(a=0.01), False)
    schema_case(
        lambda s: s["channels"][3]["calibration_model"].update(
            status="SITE_MEASURED", source="urn:site:scale:1"
        ),
        True,
    )
    schema_case(lambda s: s["channels"][3]["calibration_model"].update(status="VENDOR_DECLARED"), True)
    for val, valid in [
        ({"value": 0.1, "units": "N"}, True),
        ({"value": 0.1, "units": "N", "frame_id": "old"}, False),
        ({"value": 0, "units": "N"}, False),
    ]:
        schema_case(lambda s, v=val: s["channels"][0].update(resolution=v), valid)
    schema_case(lambda s: s.update(sensing_location="FINGERTIP_EQUIVALENT"), False)
    schema_case(lambda s: s.update(contact_localization="false"), False)
    schema_case(lambda s: s["rate"].update(hz=163), False)
    schema_case(lambda s: s["rate"]["reference_observations"][0].update(units="ms"), False)
    schema_case(lambda s: s["rate"]["reference_observations"][1].update(units="Hz"), False)
    schema_case(lambda s: s["rate"]["reference_observations"][1].update(status="DECLARED"), False)
    schema_case(lambda s: s["rate"]["reference_observations"][0].pop("source"), False)
    schema_case(lambda s: s["rate"]["reference_observations"][0].pop("context"), False)
    for rate, valid in [
        ({"status": "DECLARED"}, False),
        ({"status": "MEASURED"}, False),
        ({"status": "MEASURED", "hz": 0}, False),
        ({"status": "MEASURED", "hz": 17}, True),
        ({"status": "DECLARED", "hz": 17}, True),
    ]:
        schema_case(lambda s, r=rate: s.update(rate=r), valid)
    schema_case(lambda s: s["calibration"].pop("preconditions"), False)
    schema_case(lambda s: s["spec_source"].update(retrieved_at="yesterday"), False)
    print(
        f"SCHEMA BOUNDARIES: {schema_cases} checks for scalar quantities, closed uncalibrated models, fit/units/provenance and separation of reference observations from sensor update rate"
    )
    for sensor_name in ["left.hand.current", "right.hand.current", "left.hand.force", "right.hand.force"]:
        for extra, valid in [({}, True), ({"frame_id": "spatial-frame"}, False)]:
            updated = copy.deepcopy(bp)
            ch = next(s for s in updated["sensors"] if s["sensor_id"] == sensor_name)["channels"][0]
            ch["resolution"] = {"value": 1, "units": ch["units"], **extra}
            assert validator("body-profile").is_valid(updated) == valid, sensor_name

    def occurrences(v, location=()):
        if isinstance(v, dict):
            for k, z in v.items():
                yield from occurrences(z, location + (k,))
        elif isinstance(v, list):
            for i, z in enumerate(v):
                yield from occurrences(z, location + (i,))
        elif type(v) in (int, float) and v in (66, 163):
            yield location

    numeric_hits = [(n, loc) for n, e in examples.items() for loc in occurrences(e)]
    assert len(numeric_hits) == 4
    for n, loc in numeric_hits:
        assert (
            n == "body-profile.g1-inspire"
            and loc[0] == "sensors"
            and loc[2:4] == ("rate", "reference_observations")
            and loc[-1] == "value"
        )
        assert (
            bp["sensors"][loc[1]]["rate"]["reference_observations"][loc[-2]]["status"] == "THIRD_PARTY_MEASURED"
        )
