import json
import sqlite3
from typing import Protocol, runtime_checkable

from ...contracts.errors import LocalContractError
from ...kernel import Replan, Services
from ...model import Document, validate_intent
from ...plan import PlanNode
from ...ports import ConfirmedIntent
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
            "SELECT i.* FROM inbox i JOIN producer_cursors c USING(producer,boot) "
            "WHERE i.processed=0 AND i.seq=c.seq+1 ORDER BY i.rowid LIMIT 1"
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
            # still follows the contiguous cursor.
            position = self.store.one(
                "SELECT seq FROM producer_cursors WHERE producer=? AND boot=?",
                key,
            )
            if position is None or position["seq"] + 1 != row["seq"]:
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
