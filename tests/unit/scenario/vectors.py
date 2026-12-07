"""Evaluate vector expectations against recorded observations and their receive order."""

from .ownership import owner


def pointer(value, path):
    for token in path.lstrip("/").split("/") if path else ():
        key = token.replace("~1", "/").replace("~0", "~")
        value = value[int(key)] if isinstance(value, list) else value[key]
    return value


def check(case, fault, records):
    vector = next(v for v in case["test_vectors"] if v["when"] == fault)
    positions = {}
    labels = {}
    for a in vector["assertions"]:
        name = a["alias"]
        rows = records.get(a["record"], [])
        if a.get("optional_record") and not rows:
            continue
        assert rows, (fault, name)
        labels[name] = owner(fault, name)
        if labels[name] == "S2":
            matches = []
            for seq, value in rows:
                if selection := a.get("select"):
                    candidates = [
                        x
                        for x in pointer(value, selection["array_path"])
                        if x["resource_id"] == selection["resource_id"]
                    ]
                    if len(candidates) != 1:
                        continue
                    value = candidates[0]
                if pointer(value, a["path"]) == a["equals"]:
                    matches.append(seq)
            assert matches, (fault, name, rows)
            positions[name] = min(matches)
    for order in vector["before"]:
        first, then = order["first"], order["then"]
        if first in positions and then in positions:
            assert positions[first] < positions[then], order
    local_order = [
        (edge["first"], edge["then"], "M1 不验证")
        for edge in vector["before"]
        if any(labels.get(alias) == "M1 不验证" for alias in edge.values())
    ]
    print(fault, labels, local_order)
    return labels
