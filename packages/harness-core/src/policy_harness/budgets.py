"""Persist a clause's same-condition retry budget across attempts and restarts."""

import json
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from .canonical import jcs_bytes, sha256_digest
from .executor import Executor
from .model import Document
from .plan import PlanNode
from .recovery import Recovery
from .resolver import BoundCall
from .runtime import Stamp, definitely_before, is_fresh
from .store.sqlite import Tx


@dataclass(frozen=True)
class DeploymentPolicy:
    retry_refs: Mapping[str, str]
    limits: Mapping[str, int]
    read_change: Callable[[str], Document | None]

    def limit(self, digest: str) -> int:
        return self.limits.get(self.retry_refs.get(digest, ""), 0)


def _condition_value(value: object) -> object:
    if isinstance(value, list):
        return [_condition_value(v) for v in value]
    if isinstance(value, dict):
        # Refreshing the same grounded entity is not a change of conditions.
        entity = {"entity_id", "scene_id", "grounding", "observed_at"} <= value.keys()
        return {
            k: _condition_value(v)
            for k, v in value.items()
            if not (entity and k == "observed_at")
        }
    return value


def fingerprint(inv: Document, clauses: list[Document], missing: list[str]) -> str:
    slots = sorted(
        ((c["kind_id"], _condition_value(c["arguments"])) for c in clauses),
        key=jcs_bytes,
    )
    return sha256_digest([inv["capability_ref"], inv["params"], slots, sorted(missing)])


def record_failures(tx: Tx, task: sqlite3.Row, event: Document) -> None:
    if event["kind"] != "monitor/required_clause_unarmed":
        return
    for failure in event["detection"]["clause_failures"]:
        row = tx.db.execute(
            "SELECT b.payload AS brief,o.payload AS invocation,a.inv,a.task,a.node,a.rev,a.number FROM briefs b JOIN attempts a USING(inv) "
            "JOIN outbox o USING(inv) JOIN tasks t ON t.task=a.task AND t.rev=a.rev "
            "WHERE b.id=? AND t.body=? AND (? IS NULL OR a.task=?)",
            (
                failure["brief_id"],
                task["body"],
                event["scope"].get("task_id"),
                event["scope"].get("task_id"),
            ),
        ).fetchone()
        if row is None:
            continue
        brief = json.loads(row["brief"])
        scope = next(
            (
                c
                for c in event["detection"]["phase_contexts"]
                if c["brief_id"] == brief["brief_id"]
                and c["task_id"] == row["task"]
                and c["goal_revision"] == row["rev"]
                and c["plan_node_id"] == row["node"]
                and c["attempt"] == row["number"]
                and c.get("invocation_id") == row["inv"]
                and failure["clause_id"] in c["clause_ids"]
            ),
            None,
        )
        slot = next(
            (
                c
                for c in brief["clauses"]
                if c["clause_id"] == failure["clause_id"] and c["required"]
            ),
            None,
        )
        if not scope or not slot:
            continue
        inv = json.loads(row["invocation"])
        missing = failure.get("missing_stream_refs", [])
        tx.db.execute(
            "INSERT OR IGNORE INTO rearm_failures(event,brief,slot,task,rev,node,inv,kind,failure,fp,missing,protection,at,publisher,digest,state) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'PENDING')",
            (
                event["event_id"],
                brief["brief_id"],
                slot["clause_id"],
                row["task"],
                row["rev"],
                row["node"],
                row["inv"],
                slot["kind_id"],
                failure["failure"],
                fingerprint(inv, brief["clauses"], missing),
                jcs_bytes(missing),
                event["protection_ref"],
                jcs_bytes(event["observed_at"]),
                event["producer"]["id"],
                inv["capability_ref"]["schema_digest"],
            ),
        )


class Budgets:
    def __init__(
        self, executor: Executor, recovery: Recovery, policy: DeploymentPolicy
    ) -> None:
        self.executor, self.store, self.recovery, self.policy = (
            executor,
            executor.store,
            recovery,
            policy,
        )

    def offer_change(
        self, event: str, slot: str, observation_id: str, *, brief_id: str | None = None
    ) -> bool:
        eligible = (
            "SELECT f.* FROM rearm_failures f JOIN tasks t USING(task) WHERE f.event=? AND f.slot=? "
            "AND f.state IN ('PENDING','DENIED') AND t.state='ACTIVE' AND t.rev=f.rev "
            "AND f.inv=(SELECT inv FROM attempts WHERE (task,rev,node)=(f.task,f.rev,f.node) ORDER BY number DESC LIMIT 1)"
        )

        # An event may name the same slot on multiple briefs. Never infer
        # its owner from which of those failures happens to be eligible today.
        def candidate() -> sqlite3.Row | None:
            records = self.store.rows(
                "SELECT brief FROM rearm_failures WHERE event=? AND slot=?",
                (event, slot),
            )
            if brief_id is None and len(records) != 1:
                return None
            subject = brief_id if brief_id is not None else records[0]["brief"]
            return self.store.one(eligible + " AND f.brief=?", (event, slot, subject))

        row = candidate()
        if row is None:
            return False
        obs = self.store.one(
            "SELECT * FROM inbox WHERE task=? AND uid=? AND kind='observation' AND processed=1",
            (row["task"], observation_id),
        )
        if not obs:
            return False
        msg = json.loads(obs["payload"])
        identity = (observation_id, obs["producer"], obs["boot"], obs["seq"])
        spent = "SELECT 1 FROM condition_changes WHERE observation=? OR (producer,boot,seq)=(?,?,?)"
        witness = self.policy.read_change(msg["payload_ref"])
        expected = {
            "task": row["task"],
            "revision": row["rev"],
            "fingerprint": row["fp"],
            "observation_id": observation_id,
            "source": msg["source"],
            "producer": msg["producer"],
            "captured_at": msg["captured_at"],
        }
        if brief_id is not None:
            expected["brief_id"] = brief_id
        at = Stamp(**msg["captured_at"])
        valid = (
            witness is not None
            and all(witness.get(k) == v for k, v in expected.items())
            and msg["source"]["id"] != row["publisher"]
            and witness.get("before") != witness.get("after")
            and definitely_before(
                Stamp(**json.loads(row["at"])), at, self.executor.clock
            )
            and is_fresh(
                at, self.executor.resolver.age_ms * 1_000_000, self.executor.clock
            )
        )
        with self.store.transaction() as tx:
            if candidate() is None:
                return False
            if self.store.one(spent, identity):
                tx.event(
                    row["task"],
                    "change_evidence_denied",
                    {
                        "event": event,
                        "brief_id": row["brief"],
                        "slot": slot,
                        "observation": observation_id,
                        "reason": "duplicate_change_evidence",
                    },
                )
                return False
            if not valid:
                return False
            tx.db.execute(
                "INSERT INTO condition_changes VALUES(?,?,?,?,?)",
                (*identity, jcs_bytes(witness)),
            )
            tx.db.execute(
                "UPDATE rearm_failures SET state='CHANGED' WHERE event=? AND brief=? AND slot=?",
                (event, row["brief"], slot),
            )
            tx.event(
                row["task"],
                "condition_changed",
                {
                    "event": event,
                    "brief_id": row["brief"],
                    "slot": slot,
                    "observation": observation_id,
                },
            )
        return True

    def step(self) -> bool:
        sources = self.store.rows(
            "SELECT DISTINCT inv FROM rearm_failures WHERE state IN ('PENDING','CHANGED') ORDER BY inv"
        )
        for source in sources:
            if self._review(source["inv"]):
                return True
        return False

    def _review(self, source: str) -> bool:
        # Only the most recent attempt of a still-waiting node can authorize its successor.
        eligible = (
            "SELECT t.*,n.definition FROM attempts a JOIN tasks t ON t.task=a.task AND t.rev=a.rev "
            "JOIN nodes n ON (n.task,n.rev,n.node)=(a.task,a.rev,a.node) "
            "WHERE a.inv=? AND t.state='ACTIVE' AND (n.state IN ('WAIT','FAILED') "
            "OR (a.state='BLOCKED' AND a.eid IS NULL AND n.state IN ('REOBSERVE','READY'))) "
            "AND NOT EXISTS(SELECT 1 FROM node_fences nf WHERE (nf.task,nf.rev,nf.node)=(a.task,a.rev,a.node)) "
            "AND NOT EXISTS(SELECT 1 FROM attempts b WHERE (b.task,b.rev,b.node)=(a.task,a.rev,a.node) AND b.number>a.number)"
        )
        task = self.store.one(eligible, (source,))
        if task is None:
            return False
        node = PlanNode.from_dict(json.loads(task["definition"]))
        # World and S0 reads are outside the write transaction. Recheck local
        # eligibility, every failure, and resource fences before allocating any ID.
        bound = (
            self.executor.resolve(task, node)
            if self.recovery.settled(task["task"], task["rev"])
            else None
        )
        with self.store.transaction() as tx:
            if not self.store.one(eligible, (source,)):
                return False
            failures = self.store.rows(
                "SELECT f.*,coalesce(b.used,0) AS used, EXISTS(SELECT 1 FROM inbox i WHERE i.kind='protection' "
                "AND i.uid=f.protection AND json_extract(CAST(i.payload AS TEXT),'$.scope.body_id')=? "
                "AND coalesce(json_extract(CAST(i.payload AS TEXT),'$.scope.task_id'),f.task)=f.task "
                "AND json_extract(CAST(i.payload AS TEXT),'$.event_ref')=f.event) AS applied "
                "FROM rearm_failures f LEFT JOIN retry_budgets b USING(task,node,kind,failure) WHERE f.inv=?",
                (task["body"], source),
            )
            denied = False
            debits = set()
            for f in failures:
                if f["state"] != "PENDING":
                    continue
                limit = self.policy.limit(f["digest"])
                reason = None
                if f["failure"] != "GRACE_EXPIRED":
                    reason = "same_condition_ineligible"
                elif f["used"] >= limit:
                    reason = "budget_exhausted"
                elif (
                    isinstance(bound, BoundCall)
                    and fingerprint(
                        bound.invocation, bound.clauses, json.loads(f["missing"])
                    )
                    != f["fp"]
                ):
                    reason = "fingerprint_changed"
                if reason:
                    tx.db.execute(
                        "UPDATE rearm_failures SET state='DENIED' WHERE event=? AND brief=? AND slot=?",
                        (f["event"], f["brief"], f["slot"]),
                    )
                    tx.db.execute(
                        "UPDATE nodes SET state='FAILED' WHERE task=? AND rev=? AND node=?",
                        (f["task"], f["rev"], f["node"]),
                    )
                    tx.event(
                        f["task"],
                        reason,
                        {
                            "event": f["event"],
                            "slot": f["slot"],
                            "brief_id": f["brief"],
                            "limit": limit,
                            "fingerprint": f["fp"],
                        },
                    )
                    tx.event(
                        f["task"],
                        "dispatch_denied",
                        {
                            "event": f["event"],
                            "same_condition": reason != "fingerprint_changed",
                        },
                    )
                    denied = True
                else:
                    debits.add((f["task"], f["node"], f["kind"], f["failure"]))
            if denied:
                return True
            if (
                not failures
                or any(
                    f["state"] not in ("PENDING", "CHANGED") or not f["applied"]
                    for f in failures
                )
                or not isinstance(bound, BoundCall)
                or self.executor.retry_requires_review(task, node, budgeted=True)
                or self.executor.fenced(task, bound)
            ):
                return False
            for key in sorted(debits):
                tx.db.execute(
                    "INSERT INTO retry_budgets VALUES(?,?,?,?,1) ON CONFLICT(task,node,kind,failure) "
                    "DO UPDATE SET used=used+1",
                    key,
                )
                self.executor.cut("after_budget_debit")
            inv = self.executor.freeze(tx, task, node, bound)
            for f in failures:
                if f["state"] == "CHANGED":
                    tx.event(
                        f["task"],
                        "replan_changed",
                        {
                            "event": f["event"],
                            "brief_id": f["brief"],
                            "slot": f["slot"],
                            "invocation_id": inv["invocation_id"],
                        },
                    )
            tx.db.execute(
                "UPDATE rearm_failures SET state='REARMED' WHERE inv=?", (source,)
            )
            self.executor.cut("before_attempt_commit")
        self.executor.cut("after_attempt_commit")
        return True
