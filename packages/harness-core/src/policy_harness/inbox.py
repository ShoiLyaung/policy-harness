"""Durable Monitor stream ingestion and revision fences on the Core driver's ingress lane."""

import json
import sqlite3
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from .runtime import Stamp, is_fresh

if TYPE_CHECKING:
    from .recovery import Recovery

from .budgets import record_failures
from .canonical import jcs_bytes
from .contracts.errors import LocalContractError
from .contracts.registry import ContractRegistry
from .model import Document
from .store import Store
from .store.sqlite import Tx


@dataclass(frozen=True)
class ConfirmedIntent:
    task: str
    principal: str
    previous: int
    observation: str
    intent: Document


class AuthoritativeInputSource(Protocol):
    def recover(
        self, task: str, principal: str, revision: int, refs: tuple[str, ...]
    ) -> ConfirmedIntent | None: ...


class InboundSource(Protocol):
    def poll(self) -> tuple[str, str, Document] | None: ...


class Inbox:
    def __init__(
        self,
        store: Store,
        contracts: ContractRegistry,
        source: InboundSource,
        inputs: AuthoritativeInputSource,
        identities: dict[str, str],
    ) -> None:
        self.store, self.contracts, self.source, self.inputs, self.identities = (
            store,
            contracts,
            source,
            inputs,
            dict(identities),
        )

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
            tx.db.execute(
                "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,?)",
                (p, b, -1 if n == 0 else 0),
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
            tx.event(task, kind, m)
            cause = m["protection_ref"]
            if not self.store.one(
                "SELECT 1 FROM inbox WHERE kind='protection' AND uid=? AND task=? AND json_extract(CAST(payload AS TEXT),'$.event_ref')=?",
                (cause, task, m["event_id"]),
            ):
                tx.db.execute(
                    "INSERT OR IGNORE INTO resource_fences VALUES(?,'*',?)",
                    (body, cause),
                )
            return
        if kind == "protection":
            tx.db.execute(
                "DELETE FROM resource_fences WHERE body=? AND rid='*' AND cause=? AND EXISTS"
                "(SELECT 1 FROM inbox WHERE task=? AND kind='interrupt' AND uid=? AND json_extract(CAST(payload AS TEXT),'$.protection_ref')=?)",
                (body, m["protection_id"], task, m["event_ref"], m["protection_id"]),
            )
            for rid in m["scope"]["resource_ids"]:
                tx.db.execute(
                    "INSERT OR IGNORE INTO resource_fences VALUES(?,?,?)",
                    (body, rid, m["protection_id"]),
                )
        handles = set(m.get("interrupt", {}).get("affected_execution_ids", []))
        contexts = detection.get("phase_contexts", [])
        handles.update(c["execution_id"] for c in contexts if "execution_id" in c)
        for c in contexts:
            if "invocation_id" not in c and "execution_id" not in c:
                tx.db.execute(
                    "INSERT OR IGNORE INTO node_fences SELECT task,rev,node,?,? FROM nodes WHERE task=? AND rev=? AND node=?",
                    (
                        m["event_id"],
                        m["interrupt"]["disposition"],
                        c["task_id"],
                        c["goal_revision"],
                        c["plan_node_id"],
                    ),
                )
        for a in self.store.rows(
            "SELECT a.*,o.payload FROM attempts a JOIN outbox o USING(inv) JOIN tasks t USING(task) WHERE t.body=?",
            (body,),
        ):
            inv = json.loads(a["payload"])
            cited = any(
                c["task_id"] == a["task"]
                and c["goal_revision"] == a["rev"]
                and c["attempt"] == a["number"]
                and c["plan_node_id"] == a["node"]
                and c.get("invocation_id", a["inv"]) == a["inv"]
                for c in contexts
            )
            protected = kind == "protection" and set(
                m["scope"]["resource_ids"]
            ).intersection(r["resource_id"] for r in inv["bindings"])
            if a["state"] in ("CLOSED", "ABSENT", "REJECTED") or not (
                protected or cited or a["eid"] in handles
            ):
                continue
            if protected or m["interrupt"]["disposition"] == "CANCEL_AFFECTED":
                tx.db.execute("UPDATE outbox SET frozen=1 WHERE inv=?", (a["inv"],))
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
            record_failures(tx, t, m)

    def drain(self) -> bool:
        row = self.store.one(
            "SELECT i.* FROM inbox i JOIN producer_cursors c USING(producer,boot) LEFT JOIN "
            "resync_checkpoints cp ON cp.rowid=(SELECT max(cp2.rowid) FROM resync_checkpoints cp2 WHERE cp2.producer=i.producer AND cp2.boot=i.boot) "
            "WHERE i.processed=0 AND i.seq=coalesce(cp.processed,c.seq)+1 ORDER BY i.rowid LIMIT 1"
        )
        if row is None:
            return False
        key = (row["producer"], row["boot"])
        t = self.store.one("SELECT * FROM tasks WHERE task=?", (row["task"],))
        assert t is not None
        m = json.loads(row["payload"])
        correction = None
        seen_id = self.store.one(
            "SELECT 1 FROM inbox WHERE task=? AND producer=? AND kind=? AND uid=? AND processed=1",
            (t["task"], row["producer"], row["kind"], row["uid"]),
        )
        if (
            not seen_id
            and row["kind"] == "interrupt"
            and m["kind"] == "user/correction"
        ):
            refs = tuple(m["evidence_refs"])
            seen = {
                r[0]
                for r in self.store.rows(
                    "SELECT uid FROM inbox WHERE task=? AND kind='observation' AND processed=1 AND json_extract(CAST(payload AS TEXT),'$.utterance.speaker_authentication')='AUTHENTICATED'",
                    (t["task"],),
                )
            }
            if (
                seen.intersection(refs)
                and m["interrupt"].get("goal_revision_hint") == t["rev"]
            ):
                correction = self.inputs.recover(
                    t["task"],
                    t["principal"],
                    t["rev"],
                    tuple(ref for ref in refs if ref in seen),
                )
        with self.store.transaction() as tx:
            if (
                correction
                and correction.observation in m["evidence_refs"]
                and t["state"] != "RESYNC"
            ):
                self.revise(tx, t, correction)
            if not seen_id and row["kind"] == "observation":
                tx.event(t["task"], "observation", m)
            tx.db.execute(
                "UPDATE inbox SET processed=1 WHERE producer=? AND boot=? AND seq=?",
                (*key, row["seq"]),
            )
            adjusted = tx.db.execute(
                "UPDATE resync_checkpoints SET processed=? WHERE rowid=(SELECT max(rowid) FROM resync_checkpoints WHERE producer=? AND boot=?)",
                (row["seq"], *key),
            )
            if not adjusted.rowcount:
                tx.db.execute(
                    "UPDATE producer_cursors SET seq=? WHERE producer=? AND boot=?",
                    (row["seq"], *key),
                )
        return True

    def revise(self, tx: Tx, t: sqlite3.Row, confirmed: ConfirmedIntent) -> None:
        if (confirmed.task, confirmed.principal, confirmed.previous) != (
            t["task"],
            t["principal"],
            t["rev"],
        ):
            raise PermissionError("intent authority binding mismatch")
        new = t["rev"] + 1
        payload = jcs_bytes(confirmed.intent)
        result = tx.db.execute(
            "UPDATE tasks SET state='PLANNING',rev=?,intent=? WHERE task=? AND rev=?",
            (new, payload, t["task"], t["rev"]),
        )
        if result.rowcount != 1:
            raise ValueError("stale correction")
        tx.db.execute(
            "INSERT INTO goal_revisions VALUES(?,?,?)", (t["task"], new, payload)
        )
        tx.db.execute(
            "UPDATE outbox SET frozen=1 WHERE inv IN (SELECT inv FROM attempts WHERE task=? AND rev=?)",
            (t["task"], t["rev"]),
        )
        tx.event(
            t["task"],
            "intent_confirmed",
            {"revision": new, "observation": confirmed.observation},
        )

    def open_gap(
        self, task: str, producer: str, boot: str, first: int, high_water: int
    ) -> str:
        if self.identities.get(producer) != "MONITOR":
            raise PermissionError("unexpected publisher")
        with self.store.transaction() as tx:
            tx.db.execute(
                "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,0)", (producer, boot)
            )
            old = tx.db.execute(
                "SELECT seq FROM producer_cursors WHERE producer=? AND boot=?",
                (producer, boot),
            ).fetchone()[0]
            prior = self.store.one(
                "SELECT id FROM resync_checkpoints WHERE producer=? AND boot=? AND state='OPEN'",
                (producer, boot),
            )
            if prior:
                return str(prior["id"])
            last = self.store.one(
                "SELECT processed FROM resync_checkpoints WHERE producer=? AND boot=? ORDER BY rowid DESC LIMIT 1",
                (producer, boot),
            )
            old = last[0] if last else old
            if first <= old + 1 or high_water < first:
                raise ValueError("expected a gap beyond retention")
            cp = tx.new("resync")
            tx.db.execute(
                "INSERT INTO resync_checkpoints SELECT ?,task,rev,?,?,?,?,?,?,'OPEN',NULL FROM tasks WHERE task=?",
                (cp, producer, boot, old, first - 1, high_water, first - 1, task),
            )
            tx.db.execute("UPDATE tasks SET state='RESYNC' WHERE task=?", (task,))
            tx.db.execute(
                "UPDATE outbox SET frozen=1 WHERE inv IN (SELECT inv FROM attempts WHERE task=?)",
                (task,),
            )
            tx.event(
                task,
                "resync_open",
                {
                    "checkpoint": cp,
                    "missing": [old + 1, first - 1],
                    "baseline": first - 1,
                },
            )
        return cp

    def complete_gap(self, recovery: "Recovery") -> bool:
        cp = self.store.one(
            "SELECT * FROM resync_checkpoints WHERE state='OPEN' AND processed>=high_water ORDER BY rowid LIMIT 1"
        )
        if not cp:
            return False
        task = self.store.one("SELECT * FROM tasks WHERE task=?", (cp["task"],))
        assert task is not None
        intent = self.inputs.recover(task["task"], task["principal"], cp["rev"], ())
        if not intent or not recovery.settled(task["task"], cp["rev"]):
            return False
        ctx = recovery.executor.world.context(
            task["body"], task["task"], task["rev"], intent.intent
        )
        snap = ctx.snapshot
        if (
            snap.get("availability") != "AVAILABLE"
            or snap["boot_fenced"]
            or snap["body_ref"]["body_id"] != task["body"]
            or not is_fresh(
                Stamp(**snap["captured_at"]), 250_000_000, recovery.executor.clock
            )
        ):
            return False
        recovery.executor.cut("before_checkpoint_commit")
        with self.store.transaction() as tx:
            self.revise(tx, task, intent)
            tx.db.execute(
                "UPDATE resync_checkpoints SET state='ACTIVE',evidence=? WHERE id=?",
                (jcs_bytes([intent.observation, snap["measured_state_ref"]]), cp["id"]),
            )
            tx.event(
                task["task"],
                "resync_resumed",
                {"checkpoint": cp["id"], "revision": task["rev"] + 1},
            )
        recovery.executor.cut("after_checkpoint_commit")
        return True
