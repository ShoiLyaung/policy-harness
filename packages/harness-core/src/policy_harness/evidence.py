import base64

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .canonical import jcs_bytes
from .context import ContextSource
from .model import Wire, stamp
from .runtime import Clock, is_fresh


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
        or ("started_at" in execution) != summary["activated"]
        or result["quiescence"]["measured_state_ref"] != summary["state_ref"]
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
            row["new_generation"] <= max(g["generation"] for g in original["grants"])
            or row["new_generation"] != original["final_generation"]
            or row["recipient_owner"] != original["final_owner"]
        ):
            return False
    return True


def clearance_for(
    doc: Wire, rid: str, keys: dict[str, Ed25519PublicKey], clock: Clock
) -> str | None:
    view = doc["core_evidence"]
    summary = doc["result"]["evidence"]["controller_summary"]
    if (
        view.get("body_ref") != doc["body_ref"]
        or view.get("boot_fenced", True)
        or view.get("source") != summary["source"]
    ):
        return None
    public = keys.get(view["source"]["id"])
    live = by_resource(view["resources"]).get(rid)
    if (
        not public
        or not live
        or live["stable"] != "TRUE"
        or live["active_claims"]
        or live["protection_ids"]
        or live["dependent_execution_ids"]
        or not is_fresh(stamp(view["captured_at"]), 250_000_000, clock)
    ):
        return None
    unsettled = {
        r["resource_id"] for r in summary["resources"] if r.get("settled") is False
    }
    domain = clock.now().clock_domain
    start, end = (
        clock.bounds(stamp(t), domain)
        for t in (summary["captured_at"], view["captured_at"])
    )
    for clearance in view.get("recovery_clearances", []):
        when = clock.bounds(stamp(clearance["cleared_at"]), domain)
        cleared = set(clearance["cleared_resource_ids"])
        if (
            rid not in cleared
            or not cleared <= unsettled
            or clearance["fault_record_ref"] != summary["record_id"]
            or clearance["execution_id"] != doc["execution_id"]
            or any(
                view[k] != clearance[k]
                for k in ("controller_epoch", "protection_epoch")
            )
            or when is None
            or start is None
            or end is None
            or not start.upper <= when.lower <= when.upper <= end.lower
        ):
            continue
        payload = {
            "body_ref": view["body_ref"],
            "source": view["source"],
            "clearance": {k: v for k, v in clearance.items() if k != "attestation"},
        }
        try:
            public.verify(
                base64.b64decode(
                    clearance["attestation"], altchars=b"-_", validate=True
                ),
                jcs_bytes(payload),
            )
        except (ValueError, InvalidSignature):
            continue
        return str(clearance["record_ref"])
    return None
