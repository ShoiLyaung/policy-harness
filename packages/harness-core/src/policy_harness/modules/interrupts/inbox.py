import json
import sqlite3

from ...canonical import jcs_bytes
from ...contracts.errors import LocalContractError
from ...kernel import Turn
from ...model import Document
from ...ports import InterruptFenced, PhaseByInvocation, PhaseClosed
from ...store.sqlite import Tx
from .replay import PriorityInput, Replay


class Inbox(Replay):
    def register_stream(self, producer: str, boot: str, baseline: int) -> None:
        """Set the last consumed sequence of an explicitly negotiated new segment."""
        if producer not in self.identities or baseline < -1:
            raise ValueError("invalid publisher or cursor")
        with self.store.transaction() as tx:
            prior = self.store.one(
                "SELECT seq FROM producer_cursors WHERE producer=? AND boot=?",
                (producer, boot),
            )
            if prior and prior[0] != baseline:
                raise ValueError("cannot replace an existing cursor")
            tx.db.execute(
                "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,?)",
                (producer, boot, baseline),
            )

    def ingress(self, turn: Turn) -> bool:
        # Keep the first ordinary arrival's ingress turn. During a stream, drain
        # queued observations up to an interrupt or the source's batch boundary.
        ordinary = False
        for _ in range(32):
            delivery = self.source.poll()
            if delivery is None:
                if self.drain():
                    return True
                if ordinary:
                    turn.ingress_yields = True
                else:
                    self.observing = False
                return ordinary
            self.ingest(*delivery)
            if "observation_id" not in delivery[2]:
                self.observing = False
                return True
            ordinary = True
            if not self.observing:
                self.observing = True
                return True
        # A buffered source can select a waiting fence even when ordinary
        # packets keep arriving faster than one batch per turn.
        if isinstance(self.source, PriorityInput):
            urgent = self.source.poll_interrupt()
            if urgent is not None:
                self.ingest(*urgent)
                return True
        turn.ingress_yields = True
        return True

    def step(self) -> bool:
        delivery = self.source.poll()
        if delivery:
            self.ingest(*delivery)
            return True
        return self.drain()

    def ingest(self, identity: str, task: str, message: Document) -> None:
        role = self.identities.get(identity)
        producer = message["producer"]
        if producer["id"] != identity or role not in ("MONITOR", "S0"):
            raise PermissionError("untrusted stream producer")
        if "observation_id" in message and role == "MONITOR":
            kind, uid, schema = "observation", message["observation_id"], "observation"
        elif "event_id" in message and role == "MONITOR":
            kind, uid, schema = "interrupt", message["event_id"], "event"
        elif "protection_id" in message and role == "S0":
            kind, uid, schema = "protection", message["protection_id"], "event"
        else:
            raise PermissionError("producer cannot issue this message")
        self.contracts.validate(f"./schemas/{schema}.schema.json", message)
        p, b, n = identity, producer["boot_id"], producer["sequence"]
        t = self.store.one("SELECT * FROM tasks WHERE task=?", (task,))
        if not t or (
            "scope" in message
            and (
                message["scope"].get("task_id", task) != task
                or message["scope"]["body_id"] != t["body"]
            )
        ):
            raise PermissionError("message outside task scope")
        payload = jcs_bytes(message)
        with self.store.transaction() as tx:
            prior = self.store.one(
                "SELECT task,payload FROM inbox WHERE producer=? AND boot=? AND seq=?",
                (p, b, n),
            )
            if prior:
                if prior["task"] != task or prior["payload"] != payload:
                    raise LocalContractError("conflicting producer sequence")
                return
            # Sequence zero establishes an unregistered stream. Higher packets can
            # fence immediately, but cannot establish that earlier intent was consumed.
            if n == 0:
                tx.db.execute(
                    "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,-1)", (p, b)
                )
            duplicate = self.store.one(
                "SELECT task,payload FROM inbox WHERE producer=? AND kind=? AND uid=?",
                (p, kind, uid),
            )
            if duplicate:
                original = json.loads(duplicate["payload"])
                if duplicate["task"] != task or {
                    k: v for k, v in original.items() if k != "producer"
                } != {k: v for k, v in message.items() if k != "producer"}:
                    raise LocalContractError("conflicting stream message ID")
            tx.db.execute(
                "INSERT INTO inbox VALUES(?,?,?,?,?,?,?,0)",
                (p, b, n, task, kind, uid, payload),
            )
            if not duplicate and kind in ("interrupt", "protection"):
                self._fence(tx, t, message, kind)
        self.drain()

    def _fence(self, tx: Tx, t: sqlite3.Row, m: Document, kind: str) -> None:
        body, task = t["body"], t["task"]
        detection = m.get("detection", {})
        baseline = (
            detection.get("intent_status") == "UNKNOWN"
            and detection.get("layer") == "RULE"
            and detection.get("rule_ref", "").startswith("baseline/")
        )
        if baseline:
            if detection["rule_ref"] not in self.baseline_rules:
                raise LocalContractError("unregistered baseline rule")
            # The schema checks the dual-empty exception. With phase context
            # present, protection_ref may be absent; correlate via the S0 event_ref.
            tx.event(task, kind, m)
            ref = m.get("protection_ref")
            if not self.store.one(
                "SELECT 1 FROM inbox WHERE kind='protection' AND task=? AND (? IS NULL OR uid=?) "
                "AND json_extract(CAST(payload AS TEXT),'$.event_ref')=?",
                (task, ref, ref, m["event_id"]),
            ):
                tx.add_fence(body, "*", "BASELINE_EVENT", m["event_id"])
            return
        if kind == "protection":
            event = self.store.one(
                "SELECT payload FROM inbox WHERE task=? AND kind='interrupt' AND uid=?",
                (task, m["event_ref"]),
            )
            if event:
                original = json.loads(event["payload"])
                ref = original.get("protection_ref")
                if original["detection"].get(
                    "rule_ref"
                ) in self.baseline_rules and ref in (None, m["protection_id"]):
                    tx.remove_fence(body, "*", "BASELINE_EVENT", m["event_ref"])
            for rid in m["scope"]["resource_ids"]:
                tx.add_fence(
                    body,
                    rid,
                    "PROTECTION",
                    m["protection_id"],
                    task=task,
                    receipt=jcs_bytes(m),
                )
        handles = set(m.get("interrupt", {}).get("affected_execution_ids", []))
        scoped_task = m["scope"].get("task_id")
        contexts = [
            c
            for c in detection.get("phase_contexts", [])
            if scoped_task is None or c["task_id"] == scoped_task
        ]
        for c in contexts:
            if "invocation_id" not in c and "execution_id" not in c:
                tx.db.execute(
                    "INSERT OR IGNORE INTO node_fences SELECT n.task,n.rev,n.node,?,? FROM nodes n "
                    "JOIN tasks t ON t.task=n.task AND t.rev=n.rev WHERE n.task=? AND n.rev=? AND n.node=? "
                    "AND t.body=? AND json_extract(CAST(n.definition AS TEXT),'$.capability')=''",
                    (
                        m["event_id"],
                        m["interrupt"]["disposition"],
                        c["task_id"],
                        c["goal_revision"],
                        c["plan_node_id"],
                        body,
                    ),
                )
        for a in self.store.rows(
            "SELECT a.*,o.payload,o.frozen FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) WHERE t.body=?",
            (body,),
        ):
            phase = tx.ask(PhaseByInvocation, a["inv"])
            if phase is None and not tx.ask(PhaseClosed, a["inv"]):
                continue
            if (
                kind == "interrupt"
                and scoped_task is not None
                and a["task"] != scoped_task
            ):
                continue
            inv = json.loads(a["payload"])
            cited = any(
                c["task_id"] == a["task"]
                and c["goal_revision"] == a["rev"]
                and phase is not None
                and c["brief_id"] == phase["id"]
                and c.get("execution_id", a["eid"]) == a["eid"]
                and c["attempt"] == a["number"]
                and c["plan_node_id"] == a["node"]
                and c.get("invocation_id", a["inv"]) == a["inv"]
                for c in contexts
            )
            protected = kind == "protection" and set(
                m["scope"]["resource_ids"]
            ).intersection(r["resource_id"] for r in inv["bindings"])
            if not (protected or cited or a["eid"] in handles):
                continue
            if a["state"] in ("CLOSED", "ABSENT", "REJECTED"):
                if tx.ask(PhaseClosed, a["inv"]):
                    continue
                if not protected and m["interrupt"]["disposition"] != "CANCEL_AFFECTED":
                    continue
                if phase is not None and phase["state"] == "ACTIVE" and not a["frozen"]:
                    tx.event(
                        a["task"],
                        "control_superseded",
                        {
                            "invocation_id": a["inv"],
                            "operation": "END",
                            "replacement": "REVOKE",
                        },
                    )
            if protected or m["interrupt"]["disposition"] == "CANCEL_AFFECTED":
                tx.fence_outbox(a["task"], a["inv"])
                if a["state"] == "FROZEN":
                    tx.withdraw_frozen(a["task"], inv=a["inv"])
            else:
                tx.db.execute(
                    "INSERT OR IGNORE INTO node_fences VALUES(?,?,?,?,?)",
                    (a["task"], a["rev"], a["node"], m["event_id"], "REEVALUATE"),
                )
            tx.event(
                a["task"],
                "interrupt_fence",
                {
                    "invocation_id": a["inv"],
                    "cause": m.get("event_id", m.get("protection_id")),
                },
            )
        tx.event(task, kind, m)
        if kind == "interrupt":
            tx.emit(InterruptFenced(task, t["rev"], body, m))
