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
        self.create_keys = {}
        self.cancel_keys = {}
        self.next_status = "ADMITTED"
        self.auto_finish = True
        self.stop_fault = False
        self.faults = []
        self.calls = []
        self.exchanges = []
        self.covered_from = {"t": 0, "clock_domain": self.s0.clock.now().clock_domain}

    def inject(self, op, when, status):
        self.faults.append((op, when, status))

    def fault(self, status):
        if status == "malformed":
            return RawReply(200, "application/json", b"{")
        if status == "mismatch":
            return response(
                {
                    "protocol_version": "1.0.0",
                    "invocation_id": "other",
                    "status": "PENDING",
                }
            )
        return RawReply(
            status, "application/problem+json", b'{"reason_code":"ledger/rejected"}'
        )

    def exchange(self, req):
        self.calls.append(req.op)
        self.exchanges.append(req)
        inject = (
            self.faults.pop(0) if self.faults and self.faults[0][0] == req.op else None
        )
        if inject and inject[1] == "before":
            return self.fault(inject[2])
        reply = self.process(req)
        return self.fault(inject[2]) if inject else reply

    def process(self, req):
        now = timestamp(self.s0.clock)
        if req.op == "createExecution":
            inv = json.loads(req.body)
            identity = inv["invocation_id"]
            self.trace.append(("CREATE", identity))
            key = inv["idempotency_key"]
            if key in self.create_keys and self.create_keys[key] != inv:
                return self.fault(409)
            if identity in self.admissions:
                if self.payloads[identity] != inv:
                    return self.fault(409)
                return response(self.admissions[identity])
            eid = "exec." + identity
            record = {
                "protocol_version": "1.0.0",
                "invocation_id": identity,
                "execution_id": eid,
                "status": "ADMITTED",
            }
            self.create_keys[key] = inv
            if self.next_status != "ADMITTED":
                del record["execution_id"]
                record["status"] = self.next_status
                if self.next_status == "REJECTED":
                    record["reason_code"] = "admission/rejected"
            self.admissions[identity] = record
            self.payloads[identity] = inv
            if record["status"] != "ADMITTED":
                return response(record)
            self.admissions[identity] = {
                "protocol_version": "1.0.0",
                "invocation_id": identity,
                "status": "PENDING",
            }
            if not self.s0.can_reserve(inv):
                denied = {
                    "protocol_version": "1.0.0",
                    "invocation_id": identity,
                    "status": "REJECTED",
                    "reason_code": "admission/body_unavailable",
                }
                self.admissions[identity] = denied
                return response(denied)
            self.admissions[identity] = record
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
                "leases": [
                    {
                        **b,
                        "execution_id": eid,
                        "controller_epoch": 3,
                        "generation": self.s0.generation,
                        "expires_at": inv["start_deadline"],
                    }
                    for b in inv["bindings"]
                ],
                "cancel": {"state": "NONE"},
                "core_evidence": self.s0.evidence(),
            }
            return response(record)
        if req.op == "lookupInvocation":
            identity = req.path["invocation_id"]
            return response(
                {
                    **self.admissions.get(
                        identity,
                        {
                            "protocol_version": "1.0.0",
                            "invocation_id": identity,
                            "status": "ABSENT",
                        },
                    ),
                    "checked_at": now,
                    "ledger_covered_from": self.covered_from,
                    "core_evidence": self.s0.evidence(),
                }
            )
        if req.op == "cancelExecution":
            request = json.loads(req.body)
            key = request["idempotency_key"]
            if key in self.cancel_keys and self.cancel_keys[key] != request:
                return self.fault(409)
            self.cancel_keys[key] = request
            doc = self.executions[req.path["id"]]
            if doc["cancel"]["state"] == "NONE":
                doc["revision"] += 1
                doc["updated_at"] = now
                if "result" in doc:
                    doc["cancel"] = {"state": "TOO_LATE", "requested_at": now}
                else:
                    doc["state"] = "STOPPING"
                    doc["cancel"] = {
                        "state": "ACCEPTED",
                        "requested_at": now,
                        "accepted_at": now,
                    }
            return response(doc)
        if req.op == "getExecution":
            doc = self.executions[req.path["id"]]
            if self.auto_finish and doc["state"] in ("RUNNING", "STOPPING"):
                self.finish(doc)
            doc["core_evidence"] = self.s0.evidence()
            return response(doc)
        raise AssertionError(req.op)

    def finish(self, doc):
        inv = self.payloads[doc["invocation_id"]]
        eid = doc["execution_id"]
        now = timestamp(self.s0.clock)
        canceled = doc["state"] == "STOPPING"
        if not canceled:
            self.world.apply(inv)
        card = deepcopy(self.cards[inv["capability_ref"]["schema_digest"]])
        if canceled and self.world.held is None:
            for r in card["semantics"]["state_left"]:
                if r["role"] == "hand":
                    r["disposition"] = "RELEASED"
        record, dispositions = self.s0.settle(inv, eid, card)
        fault = canceled and self.stop_fault
        if fault:
            record["stable"] = False
            record["summary"] = "controller fault; unsettled arm and hand"
            for hist, disp in zip(record["resources"], dispositions, strict=True):
                hist["settled"] = hist["resource_id"] not in {"RA", "RH"}
                if not hist["settled"]:
                    for r in (hist, disp):
                        r["disposition"] = "QUARANTINED"
                        r.pop("maintained_token", None)
            self.s0.records[record["record_id"]] = deepcopy(record)
        doc.update(
            state="FAILED" if fault else "CANCELED" if canceled else "SUCCEEDED",
            revision=doc["revision"] + 1,
            updated_at=now,
            terminal_at=now,
            leases=[],
            core_evidence=self.s0.evidence(),
        )
        if canceled and not fault:
            doc["cancel"].update(state="COMPLETED", completed_at=now)
        doc["result"] = {
            "protocol_version": "1.0.0",
            "execution_id": eid,
            "body_ref": inv["body_ref"],
            "terminal_state": doc["state"],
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
