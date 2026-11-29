import json
from copy import deepcopy

from policy_harness.canonical import jcs_bytes
from policy_harness.model import stamp
from policy_harness.s1.port import RawReply


class FakeS1:
    def __init__(self, s0, world, cards, clock):
        self.s0, self.world, self.cards, self.clock = s0, world, cards, clock
        self.ledger, self.executions, self.inputs = {}, {}, {}
        self.calls = []
        self.auto_finish = True

    def exchange(self, req):
        self.calls.append(req)
        op = req.op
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
            value = self.create(json.loads(req.body))
        elif op == "getExecution":
            eid = req.path["id"]
            record = self.executions[eid]
            if (
                self.auto_finish
                and record["state"] == "RUNNING"
                and record.pop("_sampled", False)
            ):
                self.finish(eid)
            record["_sampled"] = True
            value = {
                **{k: v for k, v in record.items() if not k.startswith("_")},
                "core_evidence": self.s0.snapshot(),
            }
        else:
            raise AssertionError(op)
        return RawReply(200, "application/json", jcs_bytes(value))

    def create(self, inv):
        iid = inv["invocation_id"]
        if iid in self.ledger:
            return self.ledger[iid]
        eid = "exec." + iid
        value = {"protocol_version": "1.0.0", "invocation_id": iid, "status": "PENDING"}
        self.ledger[iid] = value
        self.inputs[iid] = deepcopy(inv)
        if not self.s0.activate(inv, eid):
            value.update(status="REJECTED", reason_code="admission/resource")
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
