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
from .model import Document, validate_intent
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
        *,
        baseline_rules: frozenset[str] = frozenset(),
    ) -> None:
        self.baseline_rules = baseline_rules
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
                tx.db.execute(
                    "INSERT OR IGNORE INTO resource_fences(body,rid,cause_type,cause) VALUES(?,'*','BASELINE_EVENT',?)",
                    (body, m["event_id"]),
                )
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
                    tx.db.execute(
                        "DELETE FROM resource_fences WHERE body=? AND rid='*' AND cause_type='BASELINE_EVENT' AND cause=?",
                        (body, m["event_ref"]),
                    )
            for rid in m["scope"]["resource_ids"]:
                tx.db.execute(
                    "INSERT OR IGNORE INTO resource_fences(body,rid,cause_type,cause,task,receipt) VALUES(?,?,'PROTECTION',?,?,?)",
                    (body, rid, m["protection_id"], task, jcs_bytes(m)),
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
            "SELECT a.*,o.payload,o.frozen,b.id AS brief_id,b.state AS brief_state,"
            "EXISTS(SELECT 1 FROM brief_deliveries d WHERE d.inv=a.inv AND d.pending=1) AS pending_control "
            "FROM attempts a JOIN outbox o USING(inv) JOIN briefs b USING(inv) JOIN tasks t USING(task) WHERE t.body=?",
            (body,),
        ):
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
                and c["brief_id"] == a["brief_id"]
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
                if a["brief_state"] == "ENDED" and not a["pending_control"]:
                    continue
                if not protected and m["interrupt"]["disposition"] != "CANCEL_AFFECTED":
                    continue
                if a["brief_state"] == "ACTIVE" and not a["frozen"]:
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
            record_failures(tx, t, m)

    def drain(self) -> bool:
        row = self.store.one(
            "SELECT i.*,s.baseline FROM inbox i JOIN producer_cursors c USING(producer,boot) "
            "LEFT JOIN active_replay_segments s USING(producer,boot) "
            "WHERE i.processed=0 AND i.seq=coalesce(s.processed,c.seq)+1 ORDER BY i.rowid LIMIT 1"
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
            # recover() may reenter ingestion. Only consume the delivery if it
            # still follows the same retained segment and contiguous position.
            position = self.store.one(
                "SELECT s.baseline,coalesce(s.processed,c.seq) AS processed FROM producer_cursors c "
                "LEFT JOIN active_replay_segments s USING(producer,boot) WHERE c.producer=? AND c.boot=?",
                key,
            )
            if (
                position is None
                or position["baseline"] != row["baseline"]
                or position["processed"] + 1 != row["seq"]
            ):
                return True
            if (
                correction
                and correction.observation in m["evidence_refs"]
                and t["state"] in ("ACTIVE", "PLANNING")
            ):
                self.revise(tx, t, correction)
            if not seen_id and row["kind"] == "observation":
                tx.event(t["task"], "observation", m)
            tx.db.execute(
                "UPDATE inbox SET processed=1 WHERE producer=? AND boot=? AND seq=?",
                (*key, row["seq"]),
            )
            if row["baseline"] is not None:
                tx.db.execute(
                    "UPDATE resync_checkpoints SET processed=? WHERE producer=? AND boot=? AND baseline=?",
                    (row["seq"], *key, row["baseline"]),
                )
            else:
                tx.db.execute(
                    "UPDATE producer_cursors SET seq=? WHERE producer=? AND boot=?",
                    (row["seq"], *key),
                )
        return True

    def revise(self, tx: Tx, t: sqlite3.Row, confirmed: ConfirmedIntent) -> bool:
        if (confirmed.task, confirmed.principal, confirmed.previous) != (
            t["task"],
            t["principal"],
            t["rev"],
        ):
            raise PermissionError("intent authority binding mismatch")
        if not self._valid_intent(confirmed):
            return False
        new = t["rev"] + 1
        payload = jcs_bytes(confirmed.intent)
        result = tx.db.execute(
            "UPDATE tasks SET state='PLANNING',rev=?,intent=? WHERE task=? AND rev=? AND state=? AND state IN ('ACTIVE','PLANNING','RESYNC')",
            (new, payload, t["task"], t["rev"], t["state"]),
        )
        if result.rowcount != 1:
            return False
        tx.db.execute(
            "INSERT INTO goal_revisions VALUES(?,?,?)", (t["task"], new, payload)
        )
        for a in self.store.rows(
            "SELECT inv FROM attempts WHERE task=? AND rev=?",
            (t["task"], t["rev"]),
        ):
            tx.fence_outbox(t["task"], a["inv"])
        tx.event(
            t["task"],
            "intent_confirmed",
            {"revision": new, "observation": confirmed.observation},
        )

        return True

    def _valid_intent(self, confirmation: ConfirmedIntent) -> bool:
        try:
            validate_intent(confirmation.intent, self.contracts)
        except LocalContractError:
            return False
        return True

    def open_gap(
        self, task: str, producer: str, boot: str, first: int, high_water: int
    ) -> str:
        if self.identities.get(producer) != "MONITOR":
            raise PermissionError("unexpected publisher")
        with self.store.transaction() as tx:
            t = self.store.one("SELECT rev,state FROM tasks WHERE task=?", (task,))
            if not t or t["state"] not in ("ACTIVE", "PLANNING", "RESYNC"):
                raise ValueError("gap requires an active task")
            if first < 0 or high_water < first:
                raise ValueError("invalid retained segment")
            baseline = first - 1
            key = (producer, boot)
            # An explicit retention report establishes the new segment even
            # when the publisher's original boot baseline was never negotiated.
            tx.db.execute("INSERT OR IGNORE INTO producer_cursors VALUES(?,?,-1)", key)
            prior = self.store.one(
                "SELECT * FROM resync_checkpoints WHERE producer=? AND boot=? AND task=? AND baseline=? ORDER BY rowid DESC LIMIT 1",
                (*key, task, baseline),
            )
            if prior:
                if prior["state"] == "OPEN":
                    tx.db.execute(
                        "UPDATE resync_checkpoints SET high_water=max(high_water,?) WHERE id=?",
                        (high_water, prior["id"]),
                    )
                return str(prior["id"])
            last = self.store.one(
                "SELECT * FROM active_replay_segments WHERE producer=? AND boot=?",
                key,
            )
            old = tx.db.execute(
                "SELECT seq FROM producer_cursors WHERE producer=? AND boot=?", key
            ).fetchone()[0]
            processed = baseline
            if last:
                if last["baseline"] == baseline:
                    old, processed = last["old_cursor"], last["processed"]
                else:
                    old = last["processed"]
            if first <= old + 1:
                raise ValueError("expected a gap beyond retention")
            if last and baseline > last["baseline"]:
                tx.db.execute(
                    "UPDATE resync_checkpoints SET baseline=?,processed=?,high_water=max(high_water,?) "
                    "WHERE producer=? AND boot=? AND state='OPEN'",
                    (baseline, baseline, high_water, *key),
                )
                carried = self.store.one(
                    "SELECT id FROM resync_checkpoints WHERE producer=? AND boot=? AND task=? AND state='OPEN'",
                    (*key, task),
                )
                if carried:
                    return str(carried["id"])
            cp = tx.new("resync")
            tx.db.execute(
                "INSERT INTO resync_checkpoints VALUES(?,?,?,?,?,?,?,?,?,'OPEN',NULL)",
                (cp, task, t["rev"], *key, old, baseline, high_water, processed),
            )
            tx.db.execute("UPDATE tasks SET state='RESYNC' WHERE task=?", (task,))
            for a in self.store.rows("SELECT inv FROM attempts WHERE task=?", (task,)):
                tx.fence_outbox(task, a["inv"])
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
        checkpoints = self.store.rows(
            "SELECT cp.* FROM resync_checkpoints cp JOIN tasks t USING(task) WHERE cp.state='OPEN' "
            "AND t.state='RESYNC' AND t.rev=cp.rev AND cp.processed>=cp.high_water ORDER BY cp.rowid"
        )
        return any(self._complete_checkpoint(cp, recovery) for cp in checkpoints)

    def _positions(self, task: str, rev: int) -> list[sqlite3.Row]:
        return self.store.rows(
            "SELECT id,producer,boot,baseline,high_water,processed FROM resync_checkpoints "
            "WHERE task=? AND rev=? AND state='OPEN' ORDER BY id",
            (task, rev),
        )

    def _complete_checkpoint(self, cp: sqlite3.Row, recovery: "Recovery") -> bool:
        task = self.store.one("SELECT * FROM tasks WHERE task=?", (cp["task"],))
        assert task is not None
        positions = self._positions(cp["task"], cp["rev"])
        if not positions or any(
            row["processed"] < row["high_water"] for row in positions
        ):
            return False
        intent = self.inputs.recover(task["task"], task["principal"], cp["rev"], ())
        if (
            not intent
            or not self._valid_intent(intent)
            or not recovery.settled(task["task"], cp["rev"])
        ):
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
            if self._positions(cp["task"], cp["rev"]) != positions:
                # Discard both external reads. The next step must reacquire them.
                return True
            if not self.revise(tx, task, intent):
                return False
            for row in positions:
                tx.db.execute(
                    "UPDATE resync_checkpoints SET state='ACTIVE',evidence=? WHERE id=?",
                    (
                        jcs_bytes([intent.observation, snap["measured_state_ref"]]),
                        row["id"],
                    ),
                )
                tx.event(
                    task["task"],
                    "resync_resumed",
                    {
                        "checkpoint": row["id"],
                        "revision": task["rev"] + 1,
                        "position": dict(row),
                        "intent_ref": intent.observation,
                        "measured_state_ref": snap["measured_state_ref"],
                    },
                )
        recovery.executor.cut("after_checkpoint_commit")
        return True
