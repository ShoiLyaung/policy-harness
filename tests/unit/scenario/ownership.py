EXTERNAL = {
    "F01b": {"hold", "cause", "requested"},
    "F02b": {"authoritative"},
    "F02c": {"drop", "fresh"},
}


def owner(fault, alias):
    return "M1 不验证" if alias in EXTERNAL.get(fault, set()) else "S2"
