"""Persist a clause's same-condition retry budget across attempts and restarts."""

import json
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from .canonical import jcs_bytes, sha256_digest
from .executor import Executor
from .model import Document, GapReport
from .plan import PlanNode
from .recovery import Recovery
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
            "SELECT b.payload AS brief,o.payload AS invocation,a.inv,a.node,a.rev,a.number FROM briefs b JOIN attempts a USING(inv) JOIN outbox o USING(inv) "
            "WHERE b.id=? AND a.task=? AND a.rev=?",
            (failure["brief_id"], task["task"], task["rev"]),
        ).fetchone()
        if row is None:
            continue
        brief = json.loads(row["brief"])
        scope = next(
            (
                c
                for c in event["detection"]["phase_contexts"]
                if c["brief_id"] == brief["brief_id"]
                and c["task_id"] == task["task"]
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
            "INSERT OR IGNORE INTO rearm_failures(event,slot,task,rev,node,inv,kind,failure,fp,missing,protection,at,publisher,digest,state) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'PENDING')",
            (
                event["event_id"],
                slot["clause_id"],
                task["task"],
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

    def offer_change(self, event: str, slot: str, observation_id: str) -> bool:
        row = self.store.one(
            "SELECT * FROM rearm_failures WHERE event=? AND slot=? AND state='DENIED'",
            (event, slot),
        )
        if not row:
            return False
        obs = self.store.one(
            "SELECT * FROM inbox WHERE task=? AND uid=? AND kind='observation' AND processed=1",
            (row["task"], observation_id),
        )
        if not obs:
            return False
        msg = json.loads(obs["payload"])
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
        at = Stamp(**msg["captured_at"])
        if (
            not witness
            or any(witness.get(k) != v for k, v in expected.items())
            or msg["source"]["id"] == row["publisher"]
            or witness.get("before") == witness.get("after")
            or not definitely_before(
                Stamp(**json.loads(row["at"])), at, self.executor.clock
            )
            or not is_fresh(
                at, self.executor.resolver.age_ms * 1_000_000, self.executor.clock
            )
        ):
            return False
        with self.store.transaction() as tx:
            inserted = tx.db.execute(
                "INSERT OR IGNORE INTO condition_changes VALUES(?,?,?,?,?)",
                (
                    observation_id,
                    obs["producer"],
                    obs["boot"],
                    obs["seq"],
                    jcs_bytes(witness),
                ),
            )
            if not inserted.rowcount:
                return False
            tx.db.execute(
                "UPDATE rearm_failures SET state='CHANGED' WHERE event=? AND slot=?",
                (event, slot),
            )
            tx.event(
                row["task"],
                "condition_changed",
                {"event": event, "observation": observation_id},
            )
        return True

    def step(self) -> bool:
        rows = self.store.rows(
            "SELECT f.* FROM rearm_failures f JOIN tasks t USING(task) WHERE f.rev=t.rev AND t.state='ACTIVE' "
            "AND f.state IN ('PENDING','CHANGED') ORDER BY f.rowid"
        )
        for f in rows:
            key = (f["task"], f["node"], f["kind"], f["failure"])
            used = self.store.one(
                "SELECT used FROM retry_budgets WHERE task=? AND node=? AND kind=? AND failure=?",
                key,
            )
            limit = self.policy.limit(f["digest"])
            if f["state"] == "PENDING" and (
                f["failure"] != "GRACE_EXPIRED" or (used[0] if used else 0) >= limit
            ):
                with self.store.transaction() as tx:
                    tx.db.execute(
                        "UPDATE rearm_failures SET state='DENIED' WHERE event=? AND slot=?",
                        (f["event"], f["slot"]),
                    )
                    tx.db.execute(
                        "UPDATE nodes SET state='FAILED' WHERE task=? AND rev=? AND node=?",
                        (f["task"], f["rev"], f["node"]),
                    )
                    tx.event(
                        f["task"],
                        "budget_exhausted"
                        if f["failure"] == "GRACE_EXPIRED"
                        else "same_condition_ineligible",
                        {"event": f["event"], "limit": limit, "fingerprint": f["fp"]},
                    )
                    tx.event(
                        f["task"],
                        "dispatch_denied",
                        {"event": f["event"], "same_condition": True},
                    )
                return True
            receipt = self.store.one(
                "SELECT payload FROM inbox WHERE kind='protection' AND uid=? AND task=?",
                (f["protection"], f["task"]),
            )
            if (
                not receipt
                or json.loads(receipt[0])["event_ref"] != f["event"]
                or not self.recovery.settled(f["task"], f["rev"])
            ):
                continue
            task = self.store.one("SELECT * FROM tasks WHERE task=?", (f["task"],))
            assert task is not None
            node = PlanNode(
                **json.loads(
                    self.store.db.execute(
                        "SELECT definition FROM nodes WHERE task=? AND rev=? AND node=?",
                        (f["task"], f["rev"], f["node"]),
                    ).fetchone()[0]
                )
            )
            if isinstance(self.executor.resolve(task, node), GapReport):
                continue
            return self._retry(f, key, task, node)
        return False

    def _retry(
        self, f: sqlite3.Row, key: tuple[str, ...], task: sqlite3.Row, node: PlanNode
    ) -> bool:
        def authorize(tx: Tx, inv: Document, clauses: list[Document]) -> bool:
            if f["state"] != "CHANGED":
                if fingerprint(inv, clauses, json.loads(f["missing"])) != f["fp"]:
                    return False
                limit = self.policy.limit(f["digest"])
                if limit <= 0:
                    return False
                debit = tx.db.execute(
                    "INSERT INTO retry_budgets VALUES(?,?,?,?,1) ON CONFLICT(task,node,kind,failure) DO UPDATE SET used=used+1 WHERE used<?",
                    (*key, limit),
                )
                if debit.rowcount != 1:
                    return False
                self.executor.cut("after_budget_debit")
            else:
                tx.event(
                    f["task"],
                    "replan_changed",
                    {"event": f["event"], "invocation_id": inv["invocation_id"]},
                )
            tx.db.execute(
                "UPDATE rearm_failures SET state='REARMED' WHERE event=? AND slot=?",
                (f["event"], f["slot"]),
            )
            return True

        return self.executor.prepare(task, node, authorize)
