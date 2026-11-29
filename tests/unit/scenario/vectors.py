def vector(case, name):
    return next(v for v in case["test_vectors"] if v["when"] == name)


def pointer(value, path):
    for key in path.lstrip("/").split("/"):
        key = key.replace("~1", "/").replace("~0", "~")
        value = value[int(key)] if isinstance(value, list) else value[key]
    return value


def assert_vector(spec, records, external=()):
    positions = {}
    for assertion in spec["assertions"]:
        alias = assertion["alias"]
        if alias in external:
            continue
        name = assertion["record"]
        if assertion.get("optional_record") and name not in records:
            continue
        position, value = records[name]
        if select := assertion.get("select"):
            matches = [
                r
                for r in pointer(value, select["array_path"])
                if r["resource_id"] == select["resource_id"]
            ]
            assert len(matches) == 1
            value = matches[0]
        assert pointer(value, assertion["path"]) == assertion["equals"], alias
        positions[alias] = position
    for edge in spec["before"]:
        if edge["first"] in positions and edge["then"] in positions:
            assert positions[edge["first"]] < positions[edge["then"]]
