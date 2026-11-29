from .context import ContextSource
from .model import Wire


def by_resource(rows: list[Wire]) -> dict[str, Wire]:
    index = {r["resource_id"]: r for r in rows}
    if len(index) != len(rows):
        raise ValueError("duplicate resource evidence")
    return index


def historical_join(execution: Wire, source: ContextSource) -> bool:
    result = execution["result"]
    summary = result["evidence"]["controller_summary"]
    if (
        source.controller_record(summary["record_id"]) != summary
        or summary["execution_id"] != execution["execution_id"]
        or summary["body_id"] != execution["body_ref"]["body_id"]
        or result["terminal_state"] != execution["state"]
    ):
        return False
    history = by_resource(summary["resources"])
    actual = by_resource(result["resource_dispositions"])
    if (
        set(result["acquired_resources"]) != history.keys()
        or history.keys() != actual.keys()
    ):
        return False
    for rid, row in actual.items():
        original = history[rid]
        if row["s0_record_ref"] != summary["record_id"] or any(
            row.get(k) != original.get(k)
            for k in ("disposition", "final_owner", "maintained_token")
        ):
            return False
        if row["disposition"] == "TRANSFERRED" and (
            row["new_generation"] != original["final_generation"]
            or row["recipient_owner"] != original["final_owner"]
        ):
            return False
    return True
