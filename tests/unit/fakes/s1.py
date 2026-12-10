import json
from collections import defaultdict, deque
from copy import deepcopy

from policy_harness.canonical import jcs_bytes
from policy_harness.model import stamp
from policy_harness.s1.port import RawReply


class FakeS1:
    def __init__(self, s0, world, cards, clock):
        self.s0, self.world, self.cards, self.clock = s0, world, cards, clock
        self.ledger, self.executions, self.inputs = {}, {}, {}
        self.calls = []
        self.create_keys, self.cancel_keys = {}, {}
        self.faults = defaultdict(deque)
        self.pending = False
        self.covered_from = 0
        self.cancel_finish = True
        self.auto_finish = True

    def exchange(self, req):
        self.calls.append(req)
        fault = self.faults[req.op].popleft() if self.faults[req.op] else None
        if fault and fault[0] == "before":
            return fault[1]
        result = self._handle(req)
        return fault[1] if fault else result

    def _handle(self, req):
        op = req.op
        status = 200
        if op == "getHealth":
            value = {
                "protocol_version": "1.0.0",
                "status": "ok",
                "profiles": ["core-execution"],
                "supported_versions": ["1.0.0"],
            }
        elif op == "listCapabilities":
            value = list(self.cards.values())
        elif op == "createExecution":
            inv = json.loads(req.body)
            key = inv["idempotency_key"]
            if key in self.create_keys and self.create_keys[key] != inv:
                return RawReply(
                    409,
                    "application/problem+json",
                    b'{"status":409,"reason_code":"idempotency/conflict"}',
                )
            if (
                inv["invocation_id"] in self.inputs
                and self.inputs[inv["invocation_id"]]["idempotency_key"] != key
            ):
                return RawReply(
                    409,
                    "application/problem+json",
                    b'{"status":409,"reason_code":"idempotency/invocation_reused"}',
                )
            status = 200 if key in self.create_keys else 201
            self.create_keys[key] = inv
            value = self.create(inv)
        elif op == "lookupInvocation":
            iid = req.path["invocation_id"]
            value = {
                **self.ledger.get(
                    iid,
                    {
                        "protocol_version": "1.0.0",
                        "invocation_id": iid,
                        "status": "ABSENT",
                    },
                ),
                "checked_at": stamp(self.clock.now()),
                "ledger_covered_from": {
                    "t": str(self.covered_from),
                    "clock_domain": self.clock.now().clock_domain,
                },
                "core_evidence": self.s0.snapshot(),
            }
        elif op == "cancelExecution":
            eid = req.path["id"]
            body = json.loads(req.body)
            key = body["idempotency_key"]
            if key in self.cancel_keys and self.cancel_keys[key] != body:
                return RawReply(
                    409,
                    "application/problem+json",
                    b'{"status":409,"reason_code":"idempotency/conflict"}',
                )
            self.cancel_keys[key] = body
            r = self.executions[eid]
            if r["cancel"]["state"] == "NONE":
                now = stamp(self.clock.now())
                r["revision"] += 1
                if "result" in r:
                    r["cancel"] = {"state": "TOO_LATE", "requested_at": now}
                else:
                    r.update(
                        state="STOPPING",
                        cancel={
                            "state": "ACCEPTED",
                            "requested_at": now,
                            "accepted_at": now,
                        },
                    )
            value = {
                **{k: v for k, v in r.items() if not k.startswith("_")},
                "core_evidence": self.s0.snapshot(),
            }
        elif op == "getExecution":
            eid = req.path["id"]
            record = self.executions[eid]
            if (
                self.auto_finish
                and record["state"] == "RUNNING"
                and record.pop("_sampled", False)
            ):
                self.finish(eid)
            if record["state"] == "STOPPING" and self.cancel_finish:
                self.finish(eid, "CANCELED")
                record["cancel"].update(
                    state="COMPLETED", completed_at=stamp(self.clock.now())
                )
            record["_sampled"] = True
            value = {
                **{k: v for k, v in record.items() if not k.startswith("_")},
                "core_evidence": self.s0.snapshot(),
            }
        else:
            raise AssertionError(op)
        return RawReply(status, "application/json", jcs_bytes(value))

    def create(self, inv):
        iid = inv["invocation_id"]
        if iid in self.ledger:
            return self.ledger[iid]
        value = {"protocol_version": "1.0.0", "invocation_id": iid, "status": "PENDING"}
        self.ledger[iid] = value
        self.inputs[iid] = deepcopy(inv)
        return value if self.pending else self.admit(iid)

    def admit(self, iid):
        value = self.ledger[iid]
        if value["status"] != "PENDING":
            return value
        inv = self.inputs[iid]
        eid = "exec." + iid
        if self.clock.now().t >= int(inv["start_deadline"]["t"]):
            value.update(status="REJECTED", reason_code="admission/deadline_passed")
            return value
        if not self.s0.activate(inv, eid):
            value.update(
                status="REJECTED", reason_code="admission/resource_unavailable"
            )
            return value
        value.update(status="ADMITTED", execution_id=eid)
        now = stamp(self.clock.now())
        self.executions[eid] = {
            "protocol_version": "1.0.0",
            "execution_id": eid,
            "invocation_id": iid,
            "body_ref": inv["body_ref"],
            "leases": [],
            "admitted_at": now,
            "started_at": now,
            "updated_at": now,
            "state": "RUNNING",
            "revision": 1,
            "cancel": {"state": "NONE"},
        }
        return value

    def finish(self, eid, terminal="SUCCEEDED", unsettled=()):
        r = self.executions[eid]
        inv = self.inputs[r["invocation_id"]]
        result = self.s0.finish(
            inv,
            eid,
            self.cards[inv["capability_ref"]["capability_id"]],
            terminal,
            unsettled,
        )
        if terminal == "SUCCEEDED":
            self.world.effect(inv)
        r.update(
            revision=r["revision"] + 1,
            state=terminal,
            result=result,
            terminal_at=stamp(self.clock.now()),
            updated_at=stamp(self.clock.now()),
        )
