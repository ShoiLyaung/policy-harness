import base64
from copy import deepcopy

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from policy_harness.canonical import jcs_bytes
from policy_harness.model import stamp


class FakeS0:
    def __init__(self, profile, clock):
        self.profile, self.clock = profile, clock
        self.body_ref = {k: profile[k] for k in ("body_id", "profile_revision")}
        self.controller_epoch, self.protection_epoch = 1, 1
        self.generation = 0
        self.claims, self.records, self.tokens, self.protected = {}, {}, {}, {}
        self.activations = []
        self.signer = Ed25519PrivateKey.generate()
        self.clearances = []

    def history(self, record_ref):
        return deepcopy(self.records.get(record_ref))

    def body_evidence(self, body_id):
        return self.snapshot() if body_id == self.body_ref["body_id"] else None

    def snapshot(self):
        rows = []
        for r in self.profile["resources"]:
            rid = r["resource_id"]
            claims = self.claims.get(rid, [])
            rows.append(
                {
                    "resource_id": rid,
                    "owner": claims[0]["execution_id"] if claims else "s0.local",
                    "mode_class": "RETENTION" if rid in self.tokens else "POSE_HOLD",
                    "stable": "FALSE" if claims else "TRUE",
                    "active_claims": deepcopy(claims),
                    "dependent_execution_ids": [
                        c["execution_id"] for c in claims if c["access"] == "DEPEND"
                    ],
                    "protection_ids": self.protected.get(rid, []),
                }
            )
        return {
            "availability": "AVAILABLE",
            "body_ref": self.body_ref,
            "source": {"id": "s0.local", "boot_id": "ctrl.1"},
            "captured_at": stamp(self.clock.now()),
            "controller_epoch": self.controller_epoch,
            "protection_epoch": self.protection_epoch,
            "boot_fenced": False,
            "recovery_clearances": deepcopy(self.clearances),
            "measured_state_ref": "state.current",
            "resources": rows,
        }

    def activate(self, inv, eid):
        if inv["safety"]["expected_protection_epoch"] != self.protection_epoch:
            return False
        for b in inv["bindings"]:
            rid, access = b["resource_id"], b["access"]
            if self.protected.get(rid) or (
                access in ("DRIVE", "TAKEOVER") and self.claims.get(rid)
            ):
                return False
            if access in ("TAKEOVER", "DEPEND") and self.tokens.get(rid) not in inv.get(
                "handoff_refs", []
            ):
                return False
        for b in inv["bindings"]:
            rid = b["resource_id"]
            self.generation += 1
            self.claims.setdefault(rid, []).append(
                {
                    "execution_id": eid,
                    "access": b["access"],
                    "generation": self.generation,
                }
            )
            if b["access"] == "TAKEOVER":
                del self.tokens[rid]
        self.activations.append(inv["invocation_id"])
        return True

    def finish(self, inv, eid, card, terminal="SUCCEEDED", unsettled=()):
        ref = "s0.record." + eid
        left = {r["role"]: r for r in card["semantics"]["state_left"]}
        rows, projected = [], []
        for b in inv["bindings"]:
            rid = b["resource_id"]
            claims = self.claims[rid]
            c = next(c for c in claims if c["execution_id"] == eid)
            claims.remove(c)
            disposition = "RELEASED"
            if rid in unsettled:
                disposition = "QUARANTINED"
                self.protected[rid] = [ref]
            elif (
                terminal == "SUCCEEDED"
                and left[b["role"]]["disposition"] == "KEEP_MAINTAINED"
            ):
                disposition = "MAINTAINED"
                self.tokens.setdefault(rid, "maintained." + eid + "." + rid)
            self.generation += 1
            d = {
                "resource_id": rid,
                "final_owner": "s0.local",
                "disposition": disposition,
            }
            if disposition == "MAINTAINED":
                d["maintained_token"] = self.tokens[rid]
            projected.append({**d, "s0_record_ref": ref})
            rows.append(
                {
                    **d,
                    "settled": rid not in unsettled,
                    "final_generation": self.generation,
                    "grants": [
                        {
                            "access": c["access"],
                            "generation": c["generation"],
                            "controller_epoch": self.controller_epoch,
                        }
                    ],
                }
            )
        now = stamp(self.clock.now())
        hist = {
            "record_id": ref,
            "execution_id": eid,
            "body_id": inv["body_ref"]["body_id"],
            "source": self.snapshot()["source"],
            "captured_at": now,
            "activated": True,
            "resources": rows,
            "state_ref": "state." + eid,
            "stable": not unsettled,
            "summary": "Simulation measurement",
        }
        self.records[ref] = deepcopy(hist)
        return {
            "protocol_version": "1.0.0",
            "execution_id": eid,
            "body_ref": inv["body_ref"],
            "completed_at": now,
            "terminal_state": terminal,
            "reason_code": "execution/finished",
            "effects_reported": [],
            "acquired_resources": [d["resource_id"] for d in projected],
            "resource_dispositions": projected,
            "outputs": {},
            "evidence": {"observations": [], "controller_summary": hist},
            "quiescence": {
                "measured_state_ref": hist["state_ref"],
                "protection_epoch": self.protection_epoch,
                "controller_epoch": self.controller_epoch,
            },
        }

    def clear(self, eid, resources):
        snap = self.snapshot()
        receipt = {
            "record_ref": "clear." + str(len(self.clearances)),
            "fault_record_ref": "s0.record." + eid,
            "execution_id": eid,
            "cleared_resource_ids": list(resources),
            "cleared_at": stamp(self.clock.now()),
            "controller_epoch": self.controller_epoch,
            "protection_epoch": self.protection_epoch,
        }
        body = {
            "body_ref": self.body_ref,
            "source": snap["source"],
            "clearance": receipt,
        }
        receipt["attestation"] = base64.urlsafe_b64encode(
            self.signer.sign(jcs_bytes(body))
        ).decode()
        self.clearances.append(receipt)
        for rid in resources:
            self.protected.pop(rid, None)
        return receipt

    def protect(self, event):
        self.protection_epoch += 1
        for rid in event["scope"]["resource_ids"]:
            self.protected[rid] = [event["protection_ref"]]
        return {
            "protocol_version": "1.0.0",
            "protection_id": event["protection_ref"],
            "event_ref": event["event_id"],
            "producer": {
                "id": "s0.local",
                "boot_id": "ctrl.1",
                "sequence": self.protection_epoch - 1,
            },
            "scope": event["scope"],
            "level": event["payload"]["requested_level"],
            "applied_at": stamp(self.clock.now()),
            "protection_epoch": self.protection_epoch,
        }
