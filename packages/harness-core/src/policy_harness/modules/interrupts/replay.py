import json
import sqlite3
from typing import Protocol, runtime_checkable

from ...canonical import jcs_bytes
from ...contracts.errors import LocalContractError
from ...evidence import CoreEvidence
from ...kernel import Replan, Services, Settled
from ...model import Document, validate_intent
from ...plan import PlanNode
from ...ports import ConfirmedIntent
from ...runtime import Stamp, is_fresh
from ...store.sqlite import Tx

__all__ = [
    "ConfirmedIntent",
    "InputSource",
    "IntentAuthority",
    "PriorityInput",
    "Replay",
]


class InputSource(Protocol):
    def poll(self) -> tuple[str, str, Document] | None: ...


@runtime_checkable
class PriorityInput(Protocol):
    def poll_interrupt(self) -> tuple[str, str, Document] | None: ...


class IntentAuthority(Protocol):
    def recover(
        self, task: str, principal: str, revision: int, refs: tuple[str, ...]
    ) -> ConfirmedIntent | None: ...


class Replay:
    def __init__(
        self,
        services: Services,
        source: InputSource,
        inputs: IntentAuthority,
        identities: dict[str, str],
        *,
        baseline_rules: frozenset[str] = frozenset(),
    ) -> None:
        self.observing = False
        self.services = services
        self.default_evidence = CoreEvidence(
            services.store, services.ports, services.config.age_ms
        )
        self.baseline_rules = baseline_rules
        self.store, self.contracts, self.source, self.inputs, self.identities = (
            services.store,
            services.ports.contracts,
            source,
            inputs,
            dict(identities),
        )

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
        if not tx.one(
            "SELECT 1 FROM tasks WHERE task=? AND rev=? AND state=?",
            (t["task"], t["rev"], t["state"]),
        ):
            return False
        if not self.services.bindings.require(Replan)(
            tx,
            t["task"],
            t["rev"],
            {"kind": "correction", "observation": confirmed.observation},
            confirmed.intent,
        ):
            return False
        tx.event(
            t["task"],
            "intent_confirmed",
            {"revision": t["rev"] + 1, "observation": confirmed.observation},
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

    def complete_gap(self) -> bool:
        checkpoints = self.store.rows(
            "SELECT cp.* FROM resync_checkpoints cp JOIN tasks t USING(task) WHERE cp.state='OPEN' "
            "AND t.state='RESYNC' AND t.rev=cp.rev AND cp.processed>=cp.high_water ORDER BY cp.rowid"
        )
        return any(self._complete_checkpoint(cp) for cp in checkpoints)

    def _positions(self, task: str, rev: int) -> list[sqlite3.Row]:
        return self.store.rows(
            "SELECT id,producer,boot,baseline,high_water,processed FROM resync_checkpoints "
            "WHERE task=? AND rev=? AND state='OPEN' ORDER BY id",
            (task, rev),
        )

    def _complete_checkpoint(self, cp: sqlite3.Row) -> bool:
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
            or not self.services.bindings.get(Settled, self.default_evidence.settled)(
                task["task"], cp["rev"]
            )
        ):
            return False
        ctx = self.services.ports.world.context(
            task["body"], task["task"], task["rev"], intent.intent
        )
        snap = ctx.snapshot
        try:
            self.services.ports.contracts.validate(
                "./schemas/common.schema.json#/$defs/CoreEvidence", snap
            )
        except LocalContractError:
            return False
        if (
            snap.get("availability") != "AVAILABLE"
            or snap["boot_fenced"]
            or snap["body_ref"]["body_id"] != task["body"]
            or not is_fresh(
                Stamp.from_wire(snap["captured_at"]),
                self.services.config.age_ms * 1_000_000,
                self.services.clock,
            )
        ):
            return False
        self.services.cut("before_checkpoint_commit")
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
        self.services.cut("after_checkpoint_commit")
        return True

    def reevaluate(self) -> bool:
        for row in self.store.rows(
            "SELECT f.*,n.definition FROM node_fences f JOIN nodes n USING(task,rev,node) JOIN tasks t USING(task) "
            "WHERE disposition='REEVALUATE' AND t.rev=f.rev AND t.state='ACTIVE'"
        ):
            node = PlanNode.from_dict(json.loads(row["definition"]))
            signal = self.services.ports.world.measure(
                row["task"], row["rev"], "core/reevaluate@1", node.params
            )
            if (
                signal.usable(self.services.clock, self.services.config.age_ms)
                and signal.value == "TRUE"
            ):
                with self.store.transaction() as tx:
                    tx.db.execute(
                        "DELETE FROM node_fences WHERE task=? AND rev=? AND node=? AND event=?",
                        (row["task"], row["rev"], row["node"], row["event"]),
                    )
                    tx.event(
                        row["task"],
                        "reevaluated",
                        {"node": row["node"], "observation": signal.id},
                    )
                return True
        return False
