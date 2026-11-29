"""Fence resources using authenticated terminal history and independently signed clearances."""

import base64
import json
import sqlite3
from collections.abc import Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .canonical import jcs_bytes
from .contracts.operations import Correlation, Valid
from .evidence import S0AuthorityReader, historical_join
from .executor import Executor
from .model import Document
from .runtime import Clock, Stamp, is_fresh


class AttestationVerifier:
    def __init__(self, keys: Mapping[tuple[str, str], Ed25519PublicKey]) -> None:
        self.keys = dict(keys)

    def covers(
        self,
        snap: Document,
        clearance: Document,
        hist: Document,
        rid: str,
        clock: Clock,
    ) -> bool:
        if (
            clearance["execution_id"] != hist["execution_id"]
            or clearance["fault_record_ref"] != hist["record_id"]
            or rid not in clearance["cleared_resource_ids"]
            or snap["source"]["id"] != hist["source"]["id"]
            or any(
                clearance[k] != snap[k]
                for k in ("controller_epoch", "protection_epoch")
            )
        ):
            return False
        key = self.keys.get((snap["body_ref"]["body_id"], snap["source"]["id"]))
        if key is None:
            return False
        signed = {
            "body_ref": snap["body_ref"],
            "source": snap["source"],
            "clearance": {k: v for k, v in clearance.items() if k != "attestation"},
        }
        try:
            key.verify(
                base64.b64decode(
                    clearance["attestation"], altchars=b"-_", validate=True
                ),
                jcs_bytes(signed),
            )
        except (InvalidSignature, ValueError):
            return False
        domain = clock.now().clock_domain
        fault = clock.bounds(Stamp(**hist["captured_at"]), domain)
        applied = clock.bounds(Stamp(**clearance["cleared_at"]), domain)
        measured = clock.bounds(Stamp(**snap["captured_at"]), domain)
        return (
            fault is not None
            and applied is not None
            and measured is not None
            and fault.upper <= applied.lower
            and applied.upper <= measured.lower
        )


class Recovery:
    def __init__(self, executor: Executor, authority: S0AuthorityReader) -> None:
        self.executor, self.store, self.authority = executor, executor.store, authority
        self.attest = AttestationVerifier({})

    def inspect(self, a: sqlite3.Row, execution: Document) -> bool:
        result = execution["result"]
        joined = historical_join(execution, self.authority)
        hist = result["evidence"]["controller_summary"]
        inv = json.loads(a["payload"])
        snap = execution["core_evidence"]
        live = (
            snap["availability"] == "AVAILABLE"
            and snap["body_ref"] == inv["body_ref"]
            and not snap["boot_fenced"]
            and is_fresh(
                Stamp(**snap["captured_at"]),
                self.executor.resolver.age_ms * 1_000_000,
                self.executor.clock,
            )
        )
        rows = {r["resource_id"]: r for r in snap.get("resources", [])} if live else {}
        dispositions = {r["resource_id"]: r for r in result["resource_dispositions"]}
        settled = True
        with self.store.transaction() as tx:
            for binding in inv["bindings"]:
                rid = binding["resource_id"]
                key = (inv["body_ref"]["body_id"], rid, a["eid"])
                d = dispositions.get(rid)
                known = joined and (d is not None or not hist["activated"])
                usable = bool(
                    known
                    and rid in rows
                    and rows[rid]["stable"] == "TRUE"
                    and not rows[rid]["active_claims"]
                    and not rows[rid]["dependent_execution_ids"]
                    and not rows[rid]["protection_ids"]
                )
                fault = d is not None and d["disposition"] == "QUARANTINED"
                if fault:
                    prior = self.store.one(
                        "SELECT record FROM clearances WHERE eid=? AND fault=? AND rid=? AND controller=? AND protection=?",
                        (
                            a["eid"],
                            hist["record_id"],
                            rid,
                            snap.get("controller_epoch"),
                            snap.get("protection_epoch"),
                        ),
                    )
                    clearance = next(
                        (
                            c
                            for c in snap.get("recovery_clearances", [])
                            if usable
                            and self.attest.covers(
                                snap, c, hist, rid, self.executor.clock
                            )
                        ),
                        None,
                    )
                    if clearance:
                        tx.db.execute(
                            "INSERT OR IGNORE INTO clearances VALUES(?,?,?,?,?,?)",
                            (
                                a["eid"],
                                hist["record_id"],
                                rid,
                                snap["controller_epoch"],
                                snap["protection_epoch"],
                                clearance["record_ref"],
                            ),
                        )
                        if not prior:
                            tx.event(
                                a["task"],
                                "recovery_verified",
                                {
                                    "execution_id": a["eid"],
                                    "resource_id": rid,
                                    "record_ref": clearance["record_ref"],
                                },
                            )
                    usable = usable and bool(prior or clearance)
                if not usable:
                    settled = False
                    changed = tx.db.execute(
                        "INSERT OR IGNORE INTO resource_fences VALUES(?,?,?)", key
                    )
                    if changed.rowcount:
                        tx.event(
                            a["task"],
                            "resource_quarantined",
                            {"execution_id": a["eid"], "resource_id": rid},
                        )
                else:
                    tx.db.execute(
                        "DELETE FROM resource_fences WHERE body=? AND rid=? AND cause=?",
                        key,
                    )
                if usable and d:
                    terminal_row = next(
                        row for row in hist["resources"] if row["resource_id"] == rid
                    )
                    tx.db.execute(
                        "INSERT INTO handoffs VALUES(?,?,?,?,?,?,?) ON CONFLICT(body,profile,rid) DO UPDATE SET "
                        "controller=excluded.controller,generation=excluded.generation,token=excluded.token,source=excluded.source "
                        "WHERE (excluded.controller,excluded.generation) >= (handoffs.controller,handoffs.generation)",
                        (
                            inv["body_ref"]["body_id"],
                            inv["body_ref"]["profile_revision"],
                            rid,
                            result["quiescence"]["controller_epoch"],
                            terminal_row["final_generation"],
                            d.get("maintained_token"),
                            hist["record_id"],
                        ),
                    )
                if usable:
                    for applied in self.store.rows(
                        "SELECT payload FROM inbox WHERE kind='protection' AND task=?",
                        (a["task"],),
                    ):
                        receipt = json.loads(applied[0])
                        if (
                            rid in receipt["scope"]["resource_ids"]
                            and snap["protection_epoch"] > receipt["protection_epoch"]
                            and receipt["scope"]["body_id"]
                            == inv["body_ref"]["body_id"]
                        ):
                            tx.db.execute(
                                "DELETE FROM resource_fences WHERE body=? AND rid=? AND cause=?",
                                (
                                    inv["body_ref"]["body_id"],
                                    rid,
                                    receipt["protection_id"],
                                ),
                            )
            tx.db.execute(
                "UPDATE attempts SET view=? WHERE inv=?",
                ("CURRENT" if settled else "QUARANTINED", a["inv"]),
            )
        return settled

    def step(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) WHERE a.view='QUARANTINED' "
            "AND a.state IN ('CLOSED','VERIFY') AND a.poll_at<=? ORDER BY a.poll_at LIMIT 1",
            (self.executor.clock.now().t,),
        )
        if not a:
            return False
        inv = json.loads(a["payload"])
        reply = self.executor.client.execution(
            a["eid"], expected=Correlation(invocation_id=a["inv"], **inv["body_ref"])
        )
        with self.store.transaction() as tx:
            tx.db.execute(
                "UPDATE attempts SET poll_at=? WHERE inv=?",
                (self.executor.clock.now().t + 10_000_000, a["inv"]),
            )
            accepted = isinstance(reply, Valid) and tx.apply_execution(a, reply)
        if accepted and isinstance(reply, Valid):
            self.inspect(a, dict(reply.value))
        return True

    def settled(self, task: str, rev: int) -> bool:
        for a in self.store.rows(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) WHERE a.task=? AND a.rev<=?",
            (task, rev),
        ):
            if (
                a["state"] in ("FROZEN", "BLOCKED", "ABSENT", "REJECTED")
                or a["admission"] == "REJECTED"
            ):
                continue
            e = self.store.execution(a)
            if (
                a["state"] != "CLOSED"
                or not e
                or "result" not in e
                or a["view"] != "CURRENT"
            ):
                return False
            if not historical_join(e, self.authority):
                return False
        return True
