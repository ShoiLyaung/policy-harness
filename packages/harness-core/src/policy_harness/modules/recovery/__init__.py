"""Fence resources using authenticated terminal history and independently signed clearances."""

import base64
import json
import sqlite3
from collections.abc import Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ...canonical import jcs_bytes
from ...contracts.errors import LocalContractError
from ...contracts.operations import Correlation, Valid
from ...evidence import (
    historical_join,
    matches_history,
    resource_index,
)
from ...kernel import (
    HarnessModule,
    Inspect,
    OpenHook,
    Registrar,
    SchemaFragment,
    Services,
    Settled,
    lane,
)
from ...model import Document
from ...ports import (
    ClassifyFence,
    ExecutionScope,
    FenceMatch,
    LegacyFence,
    ReadView,
    ResourceAccounted,
)
from ...runtime import Clock, Key, Stamp, is_fresh
from ...s1.port import TransportIOError
from ...store.sqlite import Tx

__all__ = ["module"]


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
            or not set(clearance["cleared_resource_ids"])
            <= {
                row["resource_id"]
                for row in hist["resources"]
                if row["disposition"] == "QUARANTINED"
            }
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
        fault = clock.bounds(Stamp.from_wire(hist["captured_at"]), domain)
        applied = clock.bounds(Stamp.from_wire(clearance["cleared_at"]), domain)
        measured = clock.bounds(Stamp.from_wire(snap["captured_at"]), domain)
        return (
            fault is not None
            and applied is not None
            and measured is not None
            and fault.upper <= applied.lower
            and applied.upper <= measured.lower
        )


class Recovery:
    def __init__(self, services: Services) -> None:
        self.services, self.store, self.authority = (
            services,
            services.store,
            services.ports.authority,
        )
        self.attest = AttestationVerifier({})

    def inspect(self, a: sqlite3.Row, execution: Document) -> bool:
        result = execution["result"]
        hist = result["evidence"]["controller_summary"]
        authority_record = self.authority.history(hist["record_id"])
        joined = matches_history(execution, authority_record)
        inv = json.loads(a["payload"])
        snap = execution["core_evidence"]
        live = (
            snap["availability"] == "AVAILABLE"
            and snap["body_ref"] == inv["body_ref"]
            and snap["source"]["id"] == hist["source"]["id"]
            and not snap["boot_fenced"]
            and is_fresh(
                Stamp.from_wire(snap["captured_at"]),
                self.services.config.age_ms * 1_000_000,
                self.services.clock,
            )
        )
        rows = resource_index(snap["resources"]) if live else None
        dispositions = {r["resource_id"]: r for r in result["resource_dispositions"]}
        scope = (
            {r["resource_id"] for r in inv["bindings"]}
            | set(result["acquired_resources"])
            | set(dispositions)
        )
        scope.update(r["resource_id"] for r in hist["resources"])
        if (
            authority_record
            and authority_record["execution_id"] == a["eid"]
            and authority_record["body_id"] == inv["body_ref"]["body_id"]
        ):
            scope.update(r["resource_id"] for r in authority_record["resources"])
        settled = joined and rows is not None
        with self.store.transaction() as tx:
            for rid in sorted(scope):
                body = inv["body_ref"]["body_id"]
                d = dispositions.get(rid)

                usable = bool(
                    joined
                    and rows is not None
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
                                snap, c, hist, rid, self.services.clock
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
                    usable = usable and clearance is not None
                if not usable:
                    settled = False
                    if tx.add_fence(body, rid, "EXECUTION", a["eid"]):
                        tx.event(
                            a["task"],
                            "resource_quarantined",
                            {"execution_id": a["eid"], "resource_id": rid},
                        )
                else:
                    tx.remove_fence(body, rid, "EXECUTION", a["eid"])
                if usable and d:
                    terminal_row = next(
                        row for row in hist["resources"] if row["resource_id"] == rid
                    )
                    tx.emit(
                        ResourceAccounted(
                            inv["body_ref"]["body_id"],
                            inv["body_ref"]["profile_revision"],
                            rid,
                            result["quiescence"]["controller_epoch"],
                            terminal_row["final_generation"],
                            d.get("maintained_token"),
                            hist["record_id"],
                        )
                    )
            tx.db.execute(
                "UPDATE attempts SET view=? WHERE inv=?",
                ("CURRENT" if settled else "QUARANTINED", a["inv"]),
            )
        return settled

    def step(self) -> bool:
        a = self.store.one(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) WHERE "
            "(a.view IN ('UNKNOWN','QUARANTINED') OR EXISTS (SELECT 1 FROM resource_fences WHERE cause_type='EXECUTION' AND cause=a.eid)) "
            "AND a.state IN ('CLOSED','VERIFY') AND a.poll_at<=? ORDER BY a.poll_at LIMIT 1",
            (self.services.clock.now().t,),
        )
        if not a:
            return False
        inv = json.loads(a["payload"])
        reply = self.services.client.execution(
            a["eid"], expected=Correlation(invocation_id=a["inv"], **inv["body_ref"])
        )
        with self.store.transaction() as tx:
            accepted = isinstance(reply, Valid) and tx.apply_execution(a, reply)
            # Only inspection can settle this read. Keep recovery schedulable across a crash.
            tx.db.execute(
                "UPDATE attempts SET view='QUARANTINED',poll_at=? WHERE inv=?",
                (self.services.clock.now().t + 10_000_000, a["inv"]),
            )
        if accepted and isinstance(reply, Valid):
            self.inspect(a, dict(reply.value))
        return True

    def protections(self) -> bool:
        """Read the body arbiter directly; a protection can outlive every execution."""
        now = self.services.clock.now()
        first = self.store.one(
            "SELECT body FROM resource_fences WHERE cause_type='PROTECTION' AND due<=? ORDER BY due,rowid LIMIT 1",
            (now.t,),
        )
        if first is None:
            return False
        body = first["body"]
        fences = self.store.rows(
            "SELECT rid,cause,task,receipt FROM resource_fences WHERE body=? AND cause_type='PROTECTION' AND due<=?",
            (body, now.t),
        )
        try:
            snapshot = self.authority.body_evidence(body)
        except TransportIOError:
            snapshot = None
        if snapshot is not None:
            try:
                self.services.ports.contracts.validate(
                    "./schemas/common.schema.json#/$defs/CoreEvidence", snapshot
                )
            except LocalContractError:
                snapshot = None
        rows = None
        if (
            snapshot
            and snapshot["availability"] == "AVAILABLE"
            and not snapshot["boot_fenced"]
            and snapshot["body_ref"]["body_id"] == body
            and is_fresh(
                Stamp.from_wire(snapshot["captured_at"]),
                self.services.config.age_ms * 1_000_000,
                self.services.clock,
            )
        ):
            rows = resource_index(snapshot["resources"])
        with self.store.transaction() as tx:
            for fence in fences:
                args = (body, fence["rid"], fence["cause"])
                receipt = json.loads(fence["receipt"])
                row = rows.get(fence["rid"]) if rows is not None else None
                if (
                    snapshot
                    and row
                    and snapshot["source"]["id"] == receipt["producer"]["id"]
                    and snapshot["protection_epoch"] > receipt["protection_epoch"]
                    and row["stable"] == "TRUE"
                    and not row["active_claims"]
                    and not row["dependent_execution_ids"]
                    and fence["cause"] not in row["protection_ids"]
                    and self._after_application(
                        snapshot["captured_at"], receipt["applied_at"]
                    )
                ):
                    if tx.remove_fence(
                        body, fence["rid"], "PROTECTION", fence["cause"]
                    ):
                        tx.event(
                            fence["task"],
                            "protection_reconciled",
                            {
                                "resource_id": fence["rid"],
                                "protection_id": fence["cause"],
                                "protection_epoch": snapshot["protection_epoch"],
                                "measured_state_ref": snapshot["measured_state_ref"],
                            },
                        )
                else:
                    tx.db.execute(
                        "UPDATE resource_fences SET due=? WHERE body=? AND rid=? AND cause=? AND cause_type='PROTECTION'",
                        (self.services.clock.now().t + 10_000_000, *args),
                    )
        return True

    def _after_application(self, measured: Document, applied: Document) -> bool:
        domain = self.services.clock.now().clock_domain
        read = self.services.clock.bounds(Stamp.from_wire(measured), domain)
        receipt = self.services.clock.bounds(Stamp.from_wire(applied), domain)
        return read is not None and receipt is not None and read.lower >= receipt.upper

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
                or self.store.one(
                    "SELECT 1 FROM resource_fences WHERE cause_type='EXECUTION' AND cause=?",
                    (a["eid"],),
                )
                is not None
            ):
                return False
            if not historical_join(e, self.authority):
                return False
        return True


Attestation = Key[AttestationVerifier]("recovery.attestation")
RecoveryHandle = Key[Recovery]("recovery.handle")


def classify(db: ReadView, f: LegacyFence) -> FenceMatch:
    if db.one(
        "SELECT 1 FROM attempts a JOIN tasks t USING(task) WHERE a.eid=? AND t.body=?",
        (f.cause, f.body),
    ):
        return True, ((f.body, f.rid, "EXECUTION", f.cause, None, None),)
    return False, ()


def restart_protections(tx: Tx) -> None:
    tx.db.execute("UPDATE resource_fences SET due=0 WHERE cause_type='PROTECTION'")


def bind_connection(registrar: Registrar) -> None:
    registrar.query(ClassifyFence, classify)
    registrar.query(
        ExecutionScope,
        lambda db, k: db.rows(
            "SELECT a.eid,o.payload FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) "
            "WHERE t.body=? AND a.inv!=? AND a.view='QUARANTINED' AND NOT EXISTS (SELECT 1 FROM resource_fences f WHERE f.cause_type='EXECUTION' AND f.cause=a.eid)",
            k,
        ),
    )
    registrar.on_open.append(
        OpenHook("driver_start", 100, restart_protections, group="restart_ledger")
    )


def bind(services: Services, registrar: Registrar) -> None:
    recovery = Recovery(services)
    recovery.attest = services.bindings.get(Attestation, recovery.attest)
    services.bindings.provide(RecoveryHandle, recovery)
    services.bindings.provide(Inspect, recovery.inspect)
    services.bindings.provide(Settled, recovery.settled)
    registrar.lanes.extend(
        (
            lane("recovery.step", 110, recovery.step),
            lane("recovery.protections", 160, recovery.protections),
        )
    )


def module() -> HarnessModule:
    schema = (
        SchemaFragment(
            "recovery",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS clearances(eid TEXT,fault TEXT,rid TEXT,controller INTEGER,protection INTEGER,record TEXT,
 PRIMARY KEY(eid,fault,rid,controller,protection))""",
            ),
        ),
    )
    return HarnessModule(
        "recovery", 50, schema, bind_connection=bind_connection, bind=bind
    )
