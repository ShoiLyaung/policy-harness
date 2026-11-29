"""Vector aliases owned by the external local controllers, supplied as scenario inputs."""

LOCAL = {
    "F01": {},
    "F01b": dict.fromkeys(("hold", "cause", "requested"), "FakeMonitor → FakeS0"),
    "F02a": {},
    "F02b": {"authoritative": "FakeS0"},
    "F02c": dict.fromkeys(("drop", "fresh"), "FakeMonitor"),
}


def ownership(case):
    return [
        (
            v["when"],
            a["alias"],
            "M1 不验证" if a["alias"] in LOCAL[v["when"]] else "must pass",
        )
        for v in case["test_vectors"]
        for a in v["assertions"]
    ]
