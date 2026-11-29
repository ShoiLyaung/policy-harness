import base64
from copy import deepcopy

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from policy_harness.canonical import jcs_bytes
from policy_harness.model import stamp, timestamp
from policy_harness.runtime import definitely_before


class FakeS0:
    def __init__(self, body, clock):
        self.body = body
        self.clock = clock
        self.epoch = 3
        self.signer = Ed25519PrivateKey.generate()
        self.clearances = []
        self.records = {}
        self.prior_grants = set()
        self.tokens = {}
        self.generation = 0
        self.claims = {}
        self.source = {"id": "s0.test", "boot_id": "controller.1"}

    def evidence(self):
        return {
            "availability": "AVAILABLE",
            "recovery_clearances": deepcopy(self.clearances),
            "body_ref": {k: self.body[k] for k in ("body_id", "profile_revision")},
            "source": self.source,
            "captured_at": timestamp(self.clock),
            "controller_epoch": 3,
            "protection_epoch": self.epoch,
            "boot_fenced": False,
            "measured_state_ref": "state.current",
            "resources": [
                {
                    "resource_id": r["resource_id"],
                    "owner": "s0.local",
                    "mode_class": "RETENTION"
                    if r["resource_id"] in self.tokens
                    else "HOLD",
                    "stable": "TRUE",
                    "active_claims": deepcopy(self.claims.get(r["resource_id"], [])),
                    "dependent_execution_ids": [],
                    "protection_ids": [],
                }
                for r in self.body["resources"]
            ],
        }

    def can_reserve(self, inv):
        return (
            inv["safety"]["expected_protection_epoch"] == self.epoch
            and definitely_before(
                self.clock.now(), stamp(inv["start_deadline"]), self.clock
            )
            and all(
                not self.claims.get(b["resource_id"])
                and (
                    b["access"] not in ("DEPEND", "TAKEOVER")
                    or self.tokens.get(b["resource_id"]) in inv.get("handoff_refs", [])
                )
                for b in inv["bindings"]
            )
        )

    def reserve(self, inv, eid):
        assert inv["safety"]["expected_protection_epoch"] == self.epoch
        for b in inv["bindings"]:
            rid = b["resource_id"]
            assert not self.claims.get(rid)
            if b["access"] in ("DEPEND", "TAKEOVER"):
                assert self.tokens[rid] in inv["handoff_refs"]
        self.prior_grants.add(inv["invocation_id"])
        self.generation += 1
        for b in inv["bindings"]:
            rid = b["resource_id"]
            if b["access"] == "TAKEOVER":
                del self.tokens[rid]
            self.claims[rid] = [
                {
                    "execution_id": eid,
                    "access": b["access"],
                    "generation": self.generation,
                }
            ]

    def settle(self, inv, eid, card):
        left = {r["role"]: r for r in card["semantics"]["state_left"]}
        history, dispositions = [], []
        ref = "terminal." + eid
        for b in inv["bindings"]:
            rid, role = b["resource_id"], b["role"]
            grants = [
                {
                    "access": claim["access"],
                    "controller_epoch": 3,
                    "generation": claim["generation"],
                }
                for claim in self.claims.pop(rid)
            ]
            maintained = left[role]["disposition"] == "KEEP_MAINTAINED"
            shared = {
                "resource_id": rid,
                "disposition": "MAINTAINED" if maintained else "RELEASED",
                "final_owner": "s0.local",
            }
            if maintained:
                self.tokens.setdefault(rid, f"token.{rid}.{self.generation}")
                shared["maintained_token"] = self.tokens[rid]
            history.append(
                {**shared, "grants": grants, "final_generation": self.generation + 1}
            )
            dispositions.append({**shared, "s0_record_ref": ref})
        record = {
            "body_id": inv["body_ref"]["body_id"],
            "execution_id": eid,
            "record_id": ref,
            "source": self.source,
            "captured_at": timestamp(self.clock),
            "summary": "settled in simulation",
            "activated": True,
            "resources": history,
            "stable": True,
            "state_ref": "state." + eid,
        }
        self.records[ref] = deepcopy(record)
        return record, dispositions

    def clear(self, eid, resources):
        summary = self.records["terminal." + eid]
        view = self.evidence()
        clearance = {
            "record_ref": "recovery." + str(len(self.clearances)),
            "execution_id": eid,
            "fault_record_ref": summary["record_id"],
            "cleared_resource_ids": list(resources),
            "controller_epoch": view["controller_epoch"],
            "protection_epoch": view["protection_epoch"],
            "cleared_at": timestamp(self.clock),
        }
        payload = {
            "body_ref": view["body_ref"],
            "source": view["source"],
            "clearance": clearance,
        }
        clearance["attestation"] = base64.urlsafe_b64encode(
            self.signer.sign(jcs_bytes(payload))
        ).decode()
        self.clearances.append(clearance)
        return clearance

    def protect(self, request):
        self.epoch += 1
        return {
            **request,
            "protocol_version": "1.0.0",
            "producer": {**self.source, "sequence": self.epoch},
            "protection_epoch": self.epoch,
            "applied_at": timestamp(self.clock),
        }
