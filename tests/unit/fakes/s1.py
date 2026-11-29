import json
from copy import deepcopy

from policy_harness.model import timestamp
from policy_harness.s1.port import RawReply


def response(doc, status=200):
    return RawReply(status, "application/json", json.dumps(doc).encode())


class FakeS1:
    def __init__(self, s0, world, cards, trace):
        self.s0, self.world, self.trace = s0, world, trace
        self.cards = {c["schema_digest"]: c for c in cards}
        self.admissions, self.executions, self.payloads = {}, {}, {}
        self.activations = 0

    def exchange(self, req):
        now = timestamp(self.s0.clock)
        if req.op == "createExecution":
            inv = json.loads(req.body)
            identity = inv["invocation_id"]
            self.trace.append(("CREATE", identity))
            if identity in self.admissions:
                assert self.payloads[identity] == inv
                return response(self.admissions[identity])
            eid = "exec." + identity
            record = {
                "protocol_version": "1.0.0",
                "invocation_id": identity,
                "execution_id": eid,
                "status": "ADMITTED",
            }
            self.admissions[identity] = record
            self.payloads[identity] = inv
            self.s0.reserve(inv, eid)
            self.activations += 1
            self.executions[eid] = {
                "protocol_version": "1.0.0",
                "invocation_id": identity,
                "execution_id": eid,
                "body_ref": inv["body_ref"],
                "state": "RUNNING",
                "revision": 2,
                "admitted_at": now,
                "started_at": now,
                "updated_at": now,
                "leases": [],
                "cancel": {"state": "NONE"},
                "core_evidence": self.s0.evidence(),
            }
            return response(record)
        if req.op == "getExecution":
            doc = self.executions[req.path["id"]]
            if doc["state"] == "RUNNING":
                self.finish(doc)
            return response(doc)
        raise AssertionError(req.op)

    def finish(self, doc):
        inv = self.payloads[doc["invocation_id"]]
        eid = doc["execution_id"]
        now = timestamp(self.s0.clock)
        self.world.apply(inv)
        record, dispositions = self.s0.settle(
            inv, eid, self.cards[inv["capability_ref"]["schema_digest"]]
        )
        doc.update(
            state="SUCCEEDED",
            revision=3,
            updated_at=now,
            terminal_at=now,
            core_evidence=self.s0.evidence(),
        )
        doc["result"] = {
            "protocol_version": "1.0.0",
            "execution_id": eid,
            "body_ref": inv["body_ref"],
            "terminal_state": "SUCCEEDED",
            "reason_code": "execution/completed",
            "completed_at": now,
            "acquired_resources": [r["resource_id"] for r in dispositions],
            "effects_reported": [],
            "evidence": {"observations": [], "controller_summary": deepcopy(record)},
            "resource_dispositions": dispositions,
            "quiescence": {
                "controller_epoch": 3,
                "protection_epoch": self.s0.epoch,
                "measured_state_ref": record["state_ref"],
            },
            "outputs": {},
        }
