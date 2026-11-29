"""Deployment-scoped retry rules and durable same-condition debits."""

import json
from collections.abc import Callable
from dataclasses import dataclass

from .canonical import sha256_digest
from .inbox import InterruptIngestor
from .model import Wire, stamp
from .plan import PlanGraph
from .runtime import Stamp, definitely_before, is_fresh


@dataclass(frozen=True)
class RetryRule:
    ref: str
    max_same: int

    def __post_init__(self) -> None:
        if not self.ref or self.max_same < 0:
            raise ValueError("invalid rearm policy")


@dataclass(frozen=True)
class ChangedCondition:
    task: str
    revision: int
    failure_event: str
    observation_id: str
    producer: str
    boot: str
    sequence: int
    captured: Stamp
    previous: str
    current: str


def fingerprint(inv: Wire, brief: Wire, missing: list[str]) -> str:
    return sha256_digest(
        [
            inv["capability_ref"],
            inv["params"],
            sorted(
                [(c["kind_id"], c["arguments"]) for c in brief["clauses"]],
                key=lambda v: v[0],
            ),
            sorted(missing),
        ]
    )


class RetryBudgets:
    def __init__(
        self,
        inbox: InterruptIngestor,
        rules: dict[tuple[str, str], RetryRule],
        observe_change: Callable[[str], ChangedCondition | None],
        trusted_observers: frozenset[str],
    ) -> None:
        self.inbox = inbox
        self.executor = inbox.executor
        self.store = inbox.store
        self.rules = dict(rules)
        self.observe_change = observe_change
        self.trusted_observers = trusted_observers

    def consider(self, task_id: str, event_id: str) -> bool:
        db = self.store.db
        task = self.store.task(task_id)
        if db.execute(
            "SELECT 1 FROM task_fences WHERE task=? AND rev=? AND cause!=?",
            (task_id, task["revision"], event_id),
        ).fetchone():
            return False
        if task["state"] not in ("FENCED", "REPLAN_REQUIRED"):
            return False
        eventrow = db.execute(
            """SELECT payload FROM inbox WHERE task=? AND kind='event' AND processed=1
                           AND json_extract(CAST(payload AS TEXT),'$.event_id')=?""",
            (task_id, event_id),
        ).fetchone()
        if not eventrow:
            return False
        event = json.loads(eventrow[0])
        if (
            event["kind"] != "monitor/required_clause_unarmed"
            or event["interrupt"]["disposition"] != "CANCEL_AFFECTED"
        ):
            return False
        receiptrow = db.execute(
            "SELECT payload FROM protection_receipts WHERE id=? AND event=? AND task=?",
            (event.get("protection_ref"), event_id, task_id),
        ).fetchone()
        if not receiptrow:
            return False
        receipt = json.loads(receiptrow[0])
        if receipt["scope"]["body_id"] != event["scope"]["body_id"] or not set(
            event["scope"]["resource_ids"]
        ) <= set(receipt["scope"]["resource_ids"]):
            return False
        failures = event["detection"]["clause_failures"]
        if len(failures) != 1:
            return False
        failure = failures[0]
        phase = next(
            (
                c
                for c in event["detection"]["phase_contexts"]
                if c["brief_id"] == failure["brief_id"]
                and failure["clause_id"] in c["clause_ids"]
                and c["task_id"] == task_id
                and c["goal_revision"] == task["revision"]
            ),
            None,
        )
        if phase is None:
            return False
        node_id = phase["plan_node_id"]
        row = db.execute(
            "SELECT * FROM attempts WHERE task=? AND rev=? AND node=? ORDER BY number DESC LIMIT 1",
            (task_id, task["revision"], node_id),
        ).fetchone()
        if (
            not row
            or row["inv"] != phase.get("invocation_id")
            or row["number"] != phase["attempt"]
        ):
            return False
        inv, brief = json.loads(row["invocation"]), json.loads(row["brief"])
        clause = next(
            (c for c in brief["clauses"] if c["clause_id"] == failure["clause_id"]),
            None,
        )
        if (
            not clause
            or not clause["required"]
            or brief["brief_id"] != phase["brief_id"]
        ):
            return False
        rule = self.rules.get(
            (inv["capability_ref"]["schema_digest"], clause["kind_id"])
        )
        if rule is None:
            return False
        fp = fingerprint(inv, brief, failure.get("missing_stream_refs", []))
        key = (task_id, node_id, clause["kind_id"], failure["failure"])
        usedrow = db.execute(
            "SELECT used FROM retry_budgets WHERE task=? AND node=? AND kind=? AND failure=?",
            key,
        ).fetchone()
        used = usedrow[0] if usedrow else 0
        change = self.observe_change(event_id)
        changed = (
            change is not None
            and change.task == task_id
            and change.revision == task["revision"]
            and change.failure_event == event_id
            and change.previous == fp
            and change.current != fp
            and change.producer in self.trusted_observers
            and change.producer != event["producer"]["id"]
            and change.observation_id not in event["evidence_refs"]
            and bool(change.boot and change.observation_id and change.current)
            and change.sequence >= 0
            and definitely_before(
                stamp(event["observed_at"]), change.captured, self.executor.clock
            )
            and is_fresh(change.captured, 250_000_000, self.executor.clock)
        )
        if (
            changed
            and change is not None
            and db.execute(
                """SELECT 1 FROM condition_changes WHERE observation=?
            OR (producer=? AND boot=? AND seq=?)""",
                (change.observation_id, change.producer, change.boot, change.sequence),
            ).fetchone()
        ):
            with self.store.transaction():
                self.store.event(
                    task_id,
                    "change_evidence_denied",
                    {
                        "event_id": event_id,
                        "observation_id": change.observation_id,
                        "reason": "duplicate_change_evidence",
                    },
                )
            return False
        if not changed and (
            used >= rule.max_same or failure["failure"] != "GRACE_EXPIRED"
        ):
            with self.store.transaction():
                if not db.execute(
                    """UPDATE tasks SET state='REPLAN_REQUIRED' WHERE id=? AND revision=?
                           AND state IN ('FENCED','REPLAN_REQUIRED')""",
                    (task_id, task["revision"]),
                ).rowcount:
                    return False
                previous = db.execute(
                    """SELECT 1 FROM task_events WHERE task=? AND kind='budget_exhausted'
                      AND json_extract(CAST(data AS TEXT),'$.event_id')=? AND json_extract(CAST(data AS TEXT),'$.condition')=?""",
                    (task_id, event_id, fp),
                ).fetchone()
                if previous is None:
                    self.store.event(
                        task_id,
                        "budget_exhausted",
                        {
                            "used": used,
                            "limit": rule.max_same,
                            "policy": rule.ref,
                            "condition": fp,
                            "failure": failure["failure"],
                            "event_id": event_id,
                        },
                    )
                    self.store.event(
                        task_id,
                        "dispatch_denied",
                        {"condition": fp, "event_id": event_id},
                    )
                db.execute(
                    "UPDATE nodes SET state='FAILED' WHERE task=? AND rev=? AND node=?",
                    (task_id, task["revision"], node_id),
                )
            return False
        if db.execute(
            """SELECT 1 FROM cancel_intents WHERE inv=? AND state IN ('QUEUED','READ')""",
            (row["inv"],),
        ).fetchone():
            return False
        if not self.inbox.settled(task_id, task["revision"]):
            return False
        node = next(n for n in PlanGraph.decode(task["graph"]).nodes if n.id == node_id)

        def authorize() -> None:
            if changed and change is not None:
                db.execute(
                    "INSERT INTO condition_changes VALUES(?,?,?,?,?)",
                    (
                        change.observation_id,
                        change.producer,
                        change.boot,
                        change.sequence,
                        change.current,
                    ),
                )
                self.store.event(
                    task_id,
                    "condition_changed",
                    {
                        "ref": change.observation_id,
                        "previous": fp,
                        "current": change.current,
                    },
                )
            else:
                db.execute(
                    """INSERT INTO retry_budgets VALUES(?,?,?,?,1) ON CONFLICT(task,node,kind,failure)
                           DO UPDATE SET used=used+1""",
                    key,
                )
                self.executor.crash("after_budget_debit")
            db.execute(
                "DELETE FROM task_fences WHERE task=? AND rev=? AND cause=?",
                (task_id, task["revision"], event_id),
            )
            db.execute(
                "UPDATE attempts SET state='RECONCILED' WHERE inv=?", (row["inv"],)
            )
            db.execute(
                "UPDATE nodes SET state='READY' WHERE task=? AND rev=? AND node=?",
                (task_id, task["revision"], node_id),
            )
            db.execute(
                "UPDATE tasks SET state='ACTIVE',gap=NULL WHERE id=?", (task_id,)
            )
            self.store.event(
                task_id,
                "rearm_authorized",
                {
                    "event_id": event_id,
                    "policy": rule.ref,
                    "changed": bool(changed),
                    "prior_invocation": row["inv"],
                },
            )

        self.executor.prepare(task, node, authorize_retry=authorize)
        return True
