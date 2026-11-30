from typing import Protocol

from .model import Document
from .runtime import Clock, Stamp, is_fresh
from .s1.client import Execution


def resource_index(rows: list[Document]) -> dict[str, Document] | None:
    indexed: dict[str, Document] = {}
    for row in rows:
        rid = row["resource_id"]
        writers = [
            claim
            for claim in row["active_claims"]
            if claim["access"] in ("DRIVE", "TAKEOVER")
        ]
        if (
            rid in indexed
            or len(writers) > 1
            or (writers and writers[0]["execution_id"] != row["owner"])
        ):
            return None
        indexed[rid] = row
    return indexed


def live_brief_evidence(
    inv: Document, execution: Execution, clock: Clock, age_ms: int
) -> bool:
    live = execution["core_evidence"]
    if (
        execution["state"] not in ("ADMITTED", "RUNNING")
        or execution["cancel"]["state"] != "NONE"
        or live["availability"] != "AVAILABLE"
        or live["boot_fenced"]
        or live["body_ref"] != inv["body_ref"]
        or live["protection_epoch"] != inv["safety"]["expected_protection_epoch"]
        or not is_fresh(Stamp(**live["captured_at"]), age_ms * 1_000_000, clock)
    ):
        return False
    rows = resource_index(live["resources"])
    if rows is None:
        return False
    for b in inv["bindings"]:
        row = rows.get(b["resource_id"])
        if not row or row["protection_ids"]:
            return False
        if b["access"] in ("DRIVE", "TAKEOVER") and any(
            c["execution_id"] != execution["execution_id"] for c in row["active_claims"]
        ):
            return False
    for lease in execution["leases"]:
        row = rows.get(lease["resource_id"])
        if (
            not row
            or lease["execution_id"] != execution["execution_id"]
            or lease["controller_epoch"] != live["controller_epoch"]
            or not any(
                all(c[k] == lease[k] for k in ("execution_id", "generation", "access"))
                for c in row["active_claims"]
            )
        ):
            return False
    return True


class S0AuthorityReader(Protocol):
    def history(self, record_ref: str) -> Document | None: ...
    def body_evidence(self, body_id: str) -> Document | None: ...


def historical_join(execution: Document, authority: S0AuthorityReader) -> bool:
    record_ref = execution["result"]["evidence"]["controller_summary"]["record_id"]
    return matches_history(execution, authority.history(record_ref))


def matches_history(execution: Document, record: Document | None) -> bool:
    result = execution["result"]
    history = result["evidence"]["controller_summary"]
    if (
        history != record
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
