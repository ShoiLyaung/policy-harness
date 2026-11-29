"""Authenticated producer streams, revision fences and durable resynchronization."""

import json
from dataclasses import dataclass
from typing import Protocol

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .canonical import jcs_bytes
from .contracts.operations import Correlation, Valid
from .evidence import by_resource, clearance_for, historical_join
from .executor import Executor
from .model import Wire, stamp
from .runtime import is_fresh


@dataclass(frozen=True)
class Confirmation:
    principal: str
    task: str
    previous_revision: int
    ref: str
    intent: Wire


class AuthoritativeInputSource(Protocol):
    def recover(self, task: str) -> Confirmation | None: ...


class InterruptIngestor:
    def __init__(
        self,
        executor: Executor,
        inputs: AuthoritativeInputSource,
        monitor_id: str,
        authority: dict[str, Ed25519PublicKey],
        baseline_rules: frozenset[str] = frozenset({"baseline/fall@1"}),
    ) -> None:
        self.executor = executor
        self.store = executor.store
        self.inputs = inputs
        self.monitor_id = monitor_id
        self.authority = authority
        self.baseline_rules = baseline_rules

    def subscribe(self, producer: str, boot: str, cursor: int) -> None:
        if producer != self.monitor_id or cursor < 0:
            raise ValueError("invalid producer subscription")
        self.store.db.execute(
            "INSERT OR IGNORE INTO producer_cursors VALUES(?,?,?)",
            (producer, boot, cursor),
        )

    def _fence(self, task_id: str, cause: str) -> None:
        task = self.store.task(task_id)
        self.store.db.execute(
            "INSERT OR IGNORE INTO task_fences VALUES(?,?,?)",
            (task_id, task["revision"], cause),
        )
        self.store.db.execute("UPDATE tasks SET state='FENCED' WHERE id=?", (task_id,))
        for row in self.store.db.execute(
            "SELECT * FROM attempts WHERE task=? AND rev=?", (task_id, task["revision"])
        ):
            if row["state"] == "FROZEN":
                self.store.db.execute(
                    "UPDATE attempts SET state='WITHDRAWN' WHERE inv=?", (row["inv"],)
                )
            elif row["state"] not in (
                "CLOSED",
                "REJECTED",
                "WITHDRAWN",
                "RECONCILED",
                "ABSENCE_PROVEN",
            ):
                self.store.enqueue_cancel(row["inv"], cause)
            self.store.db.execute(
                "INSERT OR IGNORE INTO brief_controls VALUES(?, 'REVOKE')",
                (row["inv"],),
            )
        self.store.event(
            task_id, "outbox_frozen", {"revision": task["revision"], "cause": cause}
        )

    def open_gap(
        self, task: str, producer: str, boot: str, first: int, high: int
    ) -> None:
        with self.store.transaction():
            cursor = self.store.db.execute(
                "SELECT cursor FROM producer_cursors WHERE producer=? AND boot=?",
                (producer, boot),
            ).fetchone()
            if cursor is None or first <= cursor[0] + 1 or high < first - 1:
                raise ValueError("invalid retention gap")
            self._checkpoint(
                task, producer, boot, cursor[0], first - 1, high, "retention_gap"
            )
            self._fence(task, "retention_gap")

    def _checkpoint(
        self,
        task: str,
        producer: str,
        boot: str,
        old: int,
        baseline: int,
        high: int,
        cause: str,
    ) -> None:
        self.store.db.execute(
            """INSERT OR IGNORE INTO resync_checkpoints
             (task,rev,producer,boot,old_cursor,baseline,processed,high,cause) VALUES(?,?,?,?,?,?,?,?,?)""",
            (
                task,
                self.store.task(task)["revision"],
                producer,
                boot,
                old,
                baseline,
                baseline,
                high,
                cause,
            ),
        )

    def ingest(self, task_id: str, source: str, message: Wire) -> None:
        p = message["producer"]
        if source != self.monitor_id or p["id"] != source:
            raise PermissionError("untrusted producer")
        event = "event_id" in message
        kind = "event" if event else "observation"
        self.executor.resolver.registry.contracts.validate(
            "./schemas/" + kind + ".schema.json", message
        )
        key = (source, p["boot_id"])
        if event and message["scope"].get("task_id", task_id) != task_id:
            raise PermissionError("event outside task scope")
        with self.store.transaction():
            cursor = self.store.db.execute(
                "SELECT cursor FROM producer_cursors WHERE producer=? AND boot=?", key
            ).fetchone()
            if cursor is None:
                raise ValueError("unregistered producer boot")
            doc = jcs_bytes(message)
            seq = p["sequence"]
            previous = self.store.db.execute(
                "SELECT task,payload FROM inbox WHERE producer=? AND boot=? AND seq=?",
                (*key, seq),
            ).fetchone()
            if previous:
                if previous["task"] != task_id or previous["payload"] != doc:
                    raise ValueError("conflicting producer sequence")
                return
            if seq <= cursor[0]:
                return
            self.store.db.execute(
                "INSERT INTO inbox VALUES(?,?,?,?,?,?,?)",
                (*key, seq, task_id, kind, doc, 0),
            )
            if event:
                current = self.store.task(task_id)
                contexts = message["detection"]["phase_contexts"]
                current_phase = any(
                    c["task_id"] == task_id
                    and c["goal_revision"] == current["revision"]
                    for c in contexts
                )
                live_ids = {
                    r[0]
                    for r in self.store.db.execute(
                        "SELECT execution FROM attempts WHERE task=? AND rev=? AND state='ADMITTED'",
                        (task_id, current["revision"]),
                    )
                }
                matched = bool(
                    live_ids.intersection(
                        message["interrupt"]["affected_execution_ids"]
                    )
                )
                detection = message["detection"]
                if (
                    detection["intent_status"] == "UNKNOWN"
                    and detection["layer"] == "RULE"
                    and detection["rule_ref"] in self.baseline_rules
                ):
                    actual = self.store.db.execute(
                        "SELECT 1 FROM protection_receipts WHERE id=? AND event=?",
                        (message["protection_ref"], message["event_id"]),
                    ).fetchone()
                    if not actual:
                        self.store.db.execute(
                            "INSERT OR IGNORE INTO baseline_holds VALUES(?,?,?)",
                            (
                                message["scope"]["body_id"],
                                message["event_id"],
                                message["protection_ref"],
                            ),
                        )
                        self.store.event(
                            task_id,
                            "awaiting_protection_scope",
                            {"event_id": message["event_id"]},
                        )
                elif current_phase or matched:
                    if message["interrupt"]["disposition"] == "CANCEL_AFFECTED":
                        self._fence(task_id, message["event_id"])
                    else:
                        self.store.db.execute(
                            "UPDATE tasks SET state='REEVALUATE' WHERE id=?", (task_id,)
                        )
                        self.store.event(
                            task_id, "reevaluate", {"event_id": message["event_id"]}
                        )
            self._drain(*key)

    def ingest_protection(self, task_id: str, source: str, message: Wire) -> None:
        if source not in self.authority or message["producer"]["id"] != source:
            raise PermissionError("untrusted protection source")
        self.executor.resolver.registry.contracts.validate(
            "./schemas/event.schema.json#/$defs/ProtectionReceipt", message
        )
        if message["scope"].get("task_id", task_id) != task_id:
            raise PermissionError("protection record outside task scope")
        doc = jcs_bytes(message)
        with self.store.transaction():
            old = self.store.db.execute(
                "SELECT payload FROM protection_receipts WHERE id=?",
                (message["protection_id"],),
            ).fetchone()
            if old:
                if old[0] != doc:
                    raise ValueError("conflicting protection record")
                return
            self.store.db.execute(
                "INSERT INTO protection_receipts VALUES(?,?,?,?)",
                (message["protection_id"], message["event_ref"], task_id, doc),
            )
            self.store.event(task_id, "protection_ingested", message)
            body = message["scope"]["body_id"]
            self.store.db.execute(
                "DELETE FROM baseline_holds WHERE body=? AND event=? AND protection=?",
                (body, message["event_ref"], message["protection_id"]),
            )
            affected = set()
            rows = self.store.db.execute("""SELECT a.invocation,a.task FROM attempts a JOIN tasks t ON a.task=t.id
                    WHERE a.rev=t.revision AND a.state NOT IN ('CLOSED','RECONCILED','WITHDRAWN','REJECTED','ABSENCE_PROVEN')""")
            for row in rows:
                inv = json.loads(row["invocation"])
                if inv["body_ref"]["body_id"] == body and set(
                    message["scope"]["resource_ids"]
                ).intersection(b["resource_id"] for b in inv["bindings"]):
                    affected.add(row["task"])
            for affected_task in affected:
                self._fence(affected_task, message["event_ref"])

    def _drain(self, producer: str, boot: str) -> None:
        key = (producer, boot)
        db = self.store.db
        cp = db.execute(
            """SELECT * FROM resync_checkpoints WHERE producer=? AND boot=? AND cause='retention_gap'
               ORDER BY rowid DESC LIMIT 1""",
            key,
        ).fetchone()
        position = (
            cp["processed"]
            if cp
            else db.execute(
                "SELECT cursor FROM producer_cursors WHERE producer=? AND boot=?", key
            ).fetchone()[0]
        )
        while row := db.execute(
            "SELECT * FROM inbox WHERE producer=? AND boot=? AND seq=?",
            (*key, position + 1),
        ).fetchone():
            position += 1
            message = json.loads(row["payload"])
            if not row["processed"]:
                if cp:
                    self.executor.crash("during_gap_replay")
                self.store.event(row["task"], row["kind"] + "_ingested", message)
                db.execute(
                    "UPDATE inbox SET processed=1 WHERE producer=? AND boot=? AND seq=?",
                    (*key, position),
                )
                if row["kind"] == "event" and message["kind"] == "user/correction":
                    task = self.store.task(row["task"])
                    if (
                        task["state"] == "FENCED"
                        and message["interrupt"].get(
                            "goal_revision_hint", task["revision"]
                        )
                        == task["revision"]
                    ):
                        self._checkpoint(
                            task["id"],
                            producer,
                            boot,
                            position - 1,
                            position,
                            position,
                            message["event_id"],
                        )
            if cp:
                db.execute(
                    "UPDATE resync_checkpoints SET processed=? WHERE task=? AND rev=?",
                    (position, cp["task"], cp["rev"]),
                )
            else:
                db.execute(
                    "UPDATE producer_cursors SET cursor=? WHERE producer=? AND boot=?",
                    (position, *key),
                )

    def settled(self, task: str, rev: int) -> bool:
        """Verify each exposed attempt against a fresh execution read and independent S0 history."""
        rows = list(
            self.store.db.execute(
                "SELECT * FROM attempts WHERE task=? AND rev=?", (task, rev)
            )
        )
        ready = True
        for row in rows:
            if row["state"] in ("WITHDRAWN", "ABSENCE_PROVEN", "REJECTED"):
                continue
            if not row["execution"]:
                return False
            inv = json.loads(row["invocation"])
            reply = self.executor.client.execution(
                row["execution"],
                expected=Correlation(invocation_id=row["inv"], **inv["body_ref"]),
            )
            if not isinstance(reply, Valid):
                return False
            doc: Wire = dict(reply.value)
            if "result" not in doc or not historical_join(doc, self.executor.world):
                return False
            view = doc["core_evidence"]
            if (
                view.get("availability") != "AVAILABLE"
                or view["boot_fenced"]
                or not is_fresh(
                    stamp(view["captured_at"]), 250_000_000, self.executor.clock
                )
            ):
                return False
            resources = by_resource(view["resources"])
            summary = doc["result"]["evidence"]["controller_summary"]
            fault = summary["record_id"]
            if not summary["stable"] and (doc["state"], doc["cancel"]["state"]) != (
                "FAILED",
                "ACCEPTED",
            ):
                return False
            with self.store.transaction():
                self.store.apply_execution(row["inv"], reply)
                for disp in doc["result"]["resource_dispositions"]:
                    rid = disp["resource_id"]
                    live = resources.get(rid)
                    if (
                        not live
                        or live["stable"] != "TRUE"
                        or live["active_claims"]
                        or live["protection_ids"]
                        or live["dependent_execution_ids"]
                    ):
                        ready = False
                    if disp["disposition"] != "QUARANTINED":
                        continue
                    body = inv["body_ref"]["body_id"]
                    cleared = clearance_for(
                        doc, rid, self.authority, self.executor.clock
                    )
                    if cleared:
                        self.store.db.execute(
                            "DELETE FROM resource_fences WHERE body=? AND resource=? AND cause=?",
                            (body, rid, fault),
                        )
                        self.store.event(
                            task,
                            "resource_cleared",
                            {
                                "resource_id": rid,
                                "record_ref": cleared,
                                "fault_record_ref": fault,
                            },
                        )
                    else:
                        ready = False
                        self.store.db.execute(
                            "INSERT OR IGNORE INTO resource_fences VALUES(?,?,?,?)",
                            (body, rid, fault, row["inv"]),
                        )
                        self.store.event(
                            task,
                            "resource_quarantined",
                            {"resource_id": rid, "fault_record_ref": fault},
                        )
        return ready

    def complete_resync(self, task_id: str) -> bool:
        db = self.store.db
        cp = db.execute(
            "SELECT * FROM resync_checkpoints WHERE task=? AND active=0 ORDER BY rev LIMIT 1",
            (task_id,),
        ).fetchone()
        if cp is None or cp["processed"] < cp["high"]:
            return False
        confirmation = self.inputs.recover(task_id)
        task = self.store.task(task_id)
        if (
            confirmation is None
            or confirmation.task != task_id
            or confirmation.principal != task["principal"]
            or confirmation.previous_revision != cp["rev"]
            or task["revision"] != cp["rev"]
            or task["state"] != "FENCED"
        ):
            return False
        if cp["cause"] != "retention_gap":
            rows = db.execute(
                "SELECT payload FROM inbox WHERE task=? AND processed=1 AND kind='observation'",
                (task_id,),
            )
            if not any(
                o.get("observation_id") == confirmation.ref
                and o.get("utterance", {}).get("speaker_authentication")
                == "AUTHENTICATED"
                for o in (json.loads(r[0]) for r in rows)
            ):
                return False
            event = db.execute(
                "SELECT payload FROM inbox WHERE task=? AND producer=? AND boot=? AND seq=?",
                (task_id, cp["producer"], cp["boot"], cp["baseline"]),
            ).fetchone()
            if (
                not event
                or confirmation.ref not in json.loads(event[0])["evidence_refs"]
            ):
                return False
        if db.execute(
            """SELECT 1 FROM cancel_intents c JOIN attempts a ON a.inv=c.inv
              WHERE a.task=? AND a.rev=? AND c.state!='DONE' AND a.state NOT IN ('ABSENCE_PROVEN','REJECTED')""",
            (task_id, cp["rev"]),
        ).fetchone():
            return False
        if not self.settled(task_id, cp["rev"]):
            return False
        snapshot = self.executor.world.snapshot(task).evidence
        if (
            snapshot.get("availability") != "AVAILABLE"
            or snapshot["boot_fenced"]
            or not is_fresh(
                stamp(snapshot["captured_at"]), 250_000_000, self.executor.clock
            )
        ):
            return False
        with self.store.transaction():
            if not db.execute(
                """UPDATE tasks SET revision=revision+1,intent=?,state='PLANNING',graph=NULL,gap=NULL
                WHERE id=? AND revision=? AND state='FENCED'""",
                (jcs_bytes(confirmation.intent), task_id, cp["rev"]),
            ).rowcount:
                return False
            self.store.event(
                task_id,
                "intent_confirmed",
                {"ref": confirmation.ref, "revision": cp["rev"] + 1},
            )
            db.execute(
                "UPDATE attempts SET state='RECONCILED' WHERE task=? AND rev=? AND latest IS NOT NULL",
                (task_id, cp["rev"]),
            )
            db.execute(
                "UPDATE resync_checkpoints SET active=1,evidence=? WHERE task=? AND rev=?",
                (
                    jcs_bytes([confirmation.ref, snapshot["measured_state_ref"]]),
                    task_id,
                    cp["rev"],
                ),
            )
            db.execute(
                "INSERT INTO goal_revisions VALUES(?,?,?)",
                (task_id, cp["rev"] + 1, jcs_bytes(confirmation.intent)),
            )
            self.executor.crash("before_checkpoint_commit")
            self.store.event(task_id, "resync_resumed", {"revision": cp["rev"] + 1})
        self.executor.crash("after_checkpoint_commit")
        return True
