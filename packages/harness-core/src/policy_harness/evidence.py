from typing import Protocol

from .model import Document


class S0AuthorityReader(Protocol):
    def history(self, record_ref: str) -> Document | None: ...


def historical_join(execution: Document, authority: S0AuthorityReader) -> bool:
    result = execution["result"]
    history = result["evidence"]["controller_summary"]
    if (
        history != authority.history(history["record_id"])
        or history["execution_id"] != execution["execution_id"]
        or history["body_id"] != execution["body_ref"]["body_id"]
        or result["quiescence"]["measured_state_ref"] != history["state_ref"]
        or history["activated"] != ("started_at" in execution)
    ):
        return False
    rows = {r["resource_id"]: r for r in history["resources"]}
    projected = result["resource_dispositions"]
    acquired = set(result["acquired_resources"])
    if not (
        len(rows) == len(history["resources"]) == len(projected) == len(acquired)
        and rows.keys() == acquired == {r["resource_id"] for r in projected}
    ):
        return False
    for disp in projected:
        row = rows[disp["resource_id"]]
        if (
            not row["grants"]
            or disp["s0_record_ref"] != history["record_id"]
            or any(
                disp.get(k) != row.get(k)
                for k in ("final_owner", "maintained_token", "disposition")
            )
        ):
            return False
        if (
            execution["state"] == "FAILED"
            and execution["cancel"]["state"] == "ACCEPTED"
            and row.get("settled") != (disp["disposition"] != "QUARANTINED")
        ):
            return False
        if disp["disposition"] == "TRANSFERRED" and not (
            disp["recipient_owner"] == row["final_owner"]
            and disp["new_generation"] == row["final_generation"]
            and disp["new_generation"] > max(g["generation"] for g in row["grants"])
        ):
            return False
    return True
