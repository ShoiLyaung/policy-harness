from __future__ import annotations

import json
from sqlite3 import Row
from typing import TYPE_CHECKING

from .ports import Ports, S0AuthorityReader

if TYPE_CHECKING:
    from .store.sqlite import Store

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


def qualified_live_read(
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
        or not is_fresh(Stamp.from_wire(live["captured_at"]), age_ms * 1_000_000, clock)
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


class CoreEvidence:
    def __init__(self, store: Store, ports: Ports, age_ms: int) -> None:
        self.store, self.ports, self.age_ms = store, ports, age_ms

    def history_matches(self, execution: Document) -> bool:
        return historical_join(execution, self.ports.authority)

    def inspect(self, attempt: Row, execution: Document) -> bool:
        snap = execution["core_evidence"]
        result = execution["result"]
        hist = result["evidence"]["controller_summary"]
        inv = json.loads(attempt["payload"])
        if (
            not self.history_matches(execution)
            or snap["availability"] != "AVAILABLE"
            or snap["body_ref"] != inv["body_ref"]
            or snap["source"]["id"] != hist["source"]["id"]
            or snap["boot_fenced"]
            or not is_fresh(
                Stamp.from_wire(snap["captured_at"]),
                self.age_ms * 1_000_000,
                self.ports.clock,
            )
            or any(
                r["disposition"] == "QUARANTINED"
                for r in result["resource_dispositions"]
            )
        ):
            return False
        rows = resource_index(snap["resources"])
        scope = set(result["acquired_resources"]) | {
            b["resource_id"] for b in inv["bindings"]
        }
        return rows is not None and all(
            rid in rows
            and rows[rid]["stable"] == "TRUE"
            and not rows[rid]["active_claims"]
            and not rows[rid]["dependent_execution_ids"]
            and not rows[rid]["protection_ids"]
            and not self.store.resource_fenced(inv["body_ref"]["body_id"], rid)
            for rid in scope
        )

    def settled(self, task: str, through_revision: int) -> bool:
        for a in self.store.rows(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) WHERE task=? AND rev<=?",
            (task, through_revision),
        ):
            if (
                a["state"] in ("BLOCKED", "ABSENT", "REJECTED")
                or a["admission"] == "REJECTED"
            ):
                continue
            execution = self.store.execution(a)
            if (
                a["state"] != "CLOSED"
                or a["view"] != "CURRENT"
                or not execution
                or "result" not in execution
                or not self.inspect(a, execution)
            ):
                return False
        return True
