"""Persist a clause's same-condition retry budget across attempts and restarts."""

import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

from ...canonical import jcs_bytes, sha256_digest
from ...evidence import CoreEvidence
from ...kernel import (
    Guard,
    GuardSpec,
    Migration,
    Registrar,
    Replan,
    SchemaFragment,
    Services,
    Settled,
    lane,
)
from ...model import Document
from ...plan import PlanNode
from ...ports import (
    AppliedProtection,
    AttemptPlan,
    BoundCall,
    Candidate,
    FailureRecorded,
    InterruptFenced,
    NodeBlocked,
    PhaseById,
    PhaseByInvocation,
    ProcessedObservation,
    ReviewHold,
)
from ...runtime import Key, Stamp, definitely_before, is_fresh
from ...store.sqlite import Tx

REARM_FAILURES = """CREATE TABLE IF NOT EXISTS rearm_failures(
 event TEXT,brief TEXT NOT NULL,slot TEXT,task TEXT,rev INTEGER,node TEXT,inv TEXT,kind TEXT,failure TEXT,
 fp TEXT,missing BLOB,protection TEXT,at BLOB,publisher TEXT,digest TEXT,state TEXT,PRIMARY KEY(event,brief,slot))"""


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


def fingerprint(inv: Document, clauses: Sequence[Document], missing: list[str]) -> str:
    slots = sorted(
        ((c["kind_id"], _condition_value(c["arguments"])) for c in clauses),
        key=jcs_bytes,
    )
    return sha256_digest([inv["capability_ref"], inv["params"], slots, sorted(missing)])


def record_failures(tx: Tx, notice: InterruptFenced) -> None:
    event = notice.event
    if event["kind"] != "monitor/required_clause_unarmed":
        return
    for failure in event["detection"]["clause_failures"]:
        phase = tx.ask(PhaseById, failure["brief_id"])
        if phase is None:
            continue
        row = tx.one(
            "SELECT o.payload AS invocation,a.inv,a.task,a.node,a.rev,a.number FROM attempts a "
            "JOIN outbox o USING(inv) JOIN tasks t ON t.task=a.task AND t.rev=a.rev "
            "WHERE a.inv=? AND t.body=? AND (? IS NULL OR a.task=?)",
            (
                phase["inv"],
                notice.body,
                event["scope"].get("task_id"),
                event["scope"].get("task_id"),
            ),
        )
        if row is None:
            continue
        brief = json.loads(phase["payload"])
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


# A successor plan may revisit the failed node. Keep its same-condition
# denial until independently changed conditions and settlement are both known.
SUCCESSOR = (
    "EXISTS(SELECT 1 FROM replans r WHERE r.task=f.task AND r.from_rev=f.rev AND r.to_rev=t.rev "
    "AND r.from_rev<r.to_rev AND json_extract(CAST(r.cause AS TEXT),'$.kind')='rearm_failed')"
)


class Budgets(Guard):
    def __init__(
        self,
        services: Services,
        settled: Callable[[str, int], bool],
        policy: DeploymentPolicy,
    ) -> None:
        self.services, self.store, self.settled, self.policy = (
            services,
            services.store,
            settled,
            policy,
        )

    def offer_change(
        self, event: str, slot: str, observation_id: str, *, brief_id: str | None = None
    ) -> bool:
        eligible = (
            "SELECT f.*,t.rev AS current_rev FROM rearm_failures f JOIN tasks t USING(task) WHERE f.event=? AND f.slot=? "
            "AND f.state IN ('PENDING','DENIED') AND t.state IN ('ACTIVE','PLANNING') "
            f"AND (t.rev=f.rev OR {SUCCESSOR}) "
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
        obs = self.store.ask(ProcessedObservation, (row["task"], observation_id))
        if not obs:
            return False
        msg = json.loads(obs["payload"])
        identity = (observation_id, obs["producer"], obs["boot"], obs["seq"])
        spent = "SELECT 1 FROM condition_changes WHERE observation=? OR (producer,boot,seq)=(?,?,?)"
        witness = self.policy.read_change(msg["payload_ref"])
        expected = {
            "task": row["task"],
            "revision": row["current_rev"],
            "fingerprint": row["fp"],
            "observation_id": observation_id,
            "source": msg["source"],
            "producer": msg["producer"],
            "captured_at": msg["captured_at"],
        }
        if brief_id is not None:
            expected["brief_id"] = brief_id
        at = Stamp.from_wire(msg["captured_at"])
        valid = (
            witness is not None
            and all(witness.get(k) == v for k, v in expected.items())
            and msg["source"]["id"] != row["publisher"]
            and witness.get("before") != witness.get("after")
            and definitely_before(
                Stamp.from_wire(json.loads(row["at"])), at, self.services.clock
            )
            and is_fresh(
                at,
                self.services.config.age_ms * 1_000_000,
                self.services.clock,
            )
        )
        with self.store.transaction() as tx:
            if candidate() != row:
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

    def prior_denials(self, tx: Tx, c: Candidate, b: BoundCall) -> list[sqlite3.Row]:
        return tx.rows(
            "SELECT f.* FROM rearm_failures f JOIN tasks t USING(task) JOIN outbox o USING(inv) "
            "WHERE t.task=? AND t.rev=? AND f.node=? AND f.state IN ('DENIED','CHANGED','CLEARED') "
            "AND json_extract(CAST(o.payload AS TEXT),'$.capability_ref.schema_digest')=? "
            "AND json_extract(CAST(o.payload AS TEXT),'$.params')=? "
            f"AND {SUCCESSOR}",
            (
                c.task["task"],
                c.task["rev"],
                c.node.id,
                b.card["schema_digest"],
                jcs_bytes(b.invocation["params"]).decode(),
            ),
        )

    def admit(self, tx: Tx, c: Candidate, b: BoundCall) -> bool:
        return all(f["state"] == "CLEARED" for f in self.prior_denials(tx, c, b))

    def freeze(self, tx: Tx, c: Candidate, b: BoundCall, inv: Document) -> None:
        for f in self.prior_denials(tx, c, b):
            tx.db.execute(
                "UPDATE rearm_failures SET state='REARMED' WHERE event=? AND brief=? AND slot=?",
                (f["event"], f["brief"], f["slot"]),
            )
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

    def clear_changed(self) -> bool:
        for f in self.store.rows(
            "SELECT f.*,t.body,t.rev AS current_rev FROM rearm_failures f JOIN tasks t USING(task) "
            f"WHERE f.state='CHANGED' AND t.state='ACTIVE' AND {SUCCESSOR} ORDER BY f.rowid"
        ):
            if not self.settled(f["task"], f["rev"]):
                continue
            with self.store.transaction() as tx:
                if not tx.ask(
                    AppliedProtection,
                    (f["task"], f["body"], f["event"], f["protection"]),
                ):
                    continue
                if tx.db.execute(
                    "UPDATE rearm_failures SET state='CLEARED' WHERE event=? AND brief=? AND slot=? AND state='CHANGED' "
                    "AND EXISTS(SELECT 1 FROM tasks WHERE task=? AND rev=? AND state='ACTIVE')",
                    (f["event"], f["brief"], f["slot"], f["task"], f["current_rev"]),
                ).rowcount:
                    return True
        return False

    def step(self) -> bool:
        sources = self.store.rows(
            "SELECT DISTINCT inv FROM rearm_failures WHERE state IN ('PENDING','CHANGED') ORDER BY inv"
        )
        for source in sources:
            if self._review(source["inv"]):
                return True
        return self.clear_changed()

    def _review(self, source: str) -> bool:
        # Only the most recent attempt of a still-waiting node can authorize its successor.
        eligible = (
            "SELECT t.*,n.definition FROM attempts a JOIN tasks t ON t.task=a.task AND t.rev=a.rev "
            "JOIN nodes n ON (n.task,n.rev,n.node)=(a.task,a.rev,a.node) "
            "WHERE a.inv=? AND t.state='ACTIVE' AND (n.state IN ('WAIT','FAILED') "
            "OR (a.state='BLOCKED' AND a.eid IS NULL AND n.state IN ('REOBSERVE','READY'))) "
            "AND NOT EXISTS(SELECT 1 FROM attempts b WHERE (b.task,b.rev,b.node)=(a.task,a.rev,a.node) AND b.number>a.number)"
        )
        task = self.store.one(eligible, (source,))
        if task is None or self.store.ask(
            NodeBlocked,
            (task["task"], task["rev"], json.loads(task["definition"])["id"]),
        ):
            return False
        node = PlanNode.from_dict(json.loads(task["definition"]))
        # World and S0 reads are outside the write transaction. Recheck local
        # eligibility, every failure, and resource fences before allocating any ID.
        bound = (
            self.services.dispatch.resolve(task, node)
            if self.settled(task["task"], task["rev"])
            else None
        )
        c = Candidate(task, node, source)

        def review(tx: Tx) -> AttemptPlan | bool:
            if not tx.one(eligible, (source,)) or tx.ask(
                NodeBlocked, (task["task"], task["rev"], node.id)
            ):
                return False
            failures = self.store.rows(
                "SELECT f.*,coalesce(b.used,0) AS used FROM rearm_failures f LEFT JOIN retry_budgets b USING(task,node,kind,failure) WHERE f.inv=?",
                (source,),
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
                # Preserve attribution on other briefs superseded by this decision.
                tx.db.execute(
                    "UPDATE rearm_failures SET state='DENIED' WHERE task=? AND rev=? AND state='PENDING' "
                    "AND failure!='GRACE_EXPIRED'",
                    (task["task"], task["rev"]),
                )
                self.services.bindings.require(Replan)(
                    tx,
                    task["task"],
                    task["rev"],
                    {"kind": "rearm_failed", "node": node.id, "invocation_id": source},
                )
                return True
            if (
                not failures
                or any(
                    f["state"] not in ("PENDING", "CHANGED")
                    or not tx.ask(
                        AppliedProtection,
                        (f["task"], task["body"], f["event"], f["protection"]),
                    )
                    for f in failures
                )
                or not isinstance(bound, BoundCall)
                or tx.ask(ReviewHold, c)
            ):
                return False

            def debit(tx: Tx) -> None:
                for key in sorted(debits):
                    tx.db.execute(
                        "INSERT INTO retry_budgets VALUES(?,?,?,?,1) ON CONFLICT(task,node,kind,failure) "
                        "DO UPDATE SET used=used+1",
                        key,
                    )
                    self.services.cut("after_budget_debit")

            def rearm(tx: Tx, inv: Document) -> bool:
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
                return True

            return AttemptPlan(bound, before_freeze=debit, after_freeze=rearm)

        return self.services.dispatch.prepare_attempt(c, review)


Policy = Key[DeploymentPolicy]("budgets.policy")
BudgetHandle = Key[Budgets]("budgets.handle")


def rekey(tx: Tx) -> None:
    tx.db.execute("ALTER TABLE rearm_failures RENAME TO old_failures")
    tx.db.execute(REARM_FAILURES)
    for row in tx.rows("SELECT * FROM old_failures"):
        phase = tx.ask(PhaseByInvocation, row["inv"])
        if phase is None:
            raise ValueError("cannot migrate failure without its frozen brief")
        tx.db.execute(
            "INSERT INTO rearm_failures(event,slot,task,rev,node,inv,kind,failure,fp,missing,protection,at,publisher,digest,state,brief) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (*row, phase["id"]),
        )
    tx.db.execute("DROP TABLE old_failures")


def bind_connection(registrar: Registrar) -> None:
    registrar.subscribe(InterruptFenced, 60, record_failures)
    registrar.query(
        FailureRecorded,
        lambda db, k: (
            db.one(
                "SELECT 1 FROM rearm_failures WHERE inv=? AND event=? AND publisher=?",
                k,
            )
            is not None
        ),
    )


def bind(services: Services, registrar: Registrar) -> None:
    default = CoreEvidence(services.store, services.ports, services.config.age_ms)
    budgets = Budgets(
        services,
        services.bindings.get(Settled, default.settled),
        services.bindings.get(Policy, DeploymentPolicy({}, {}, lambda ref: None)),
    )
    services.bindings.provide(BudgetHandle, budgets)
    registrar.guards.extend(
        (
            GuardSpec("admit", 60, "monitoring.rearm", budgets),
            GuardSpec("freeze", 60, "monitoring.rearm", budgets),
        )
    )
    registrar.lanes.append(lane("monitoring.review", 230, budgets.step))


def storage() -> tuple[tuple[SchemaFragment, ...], tuple[Migration, ...]]:
    schema = (
        SchemaFragment(
            "budgets",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS retry_budgets(task TEXT,node TEXT,kind TEXT,failure TEXT,used INTEGER NOT NULL CHECK(used>=0),
 PRIMARY KEY(task,node,kind,failure))""",
                REARM_FAILURES,
                """CREATE TABLE IF NOT EXISTS condition_changes(observation TEXT PRIMARY KEY,producer TEXT,boot TEXT,seq INTEGER,witness BLOB,UNIQUE(producer,boot,seq))""",
            ),
        ),
    )
    migrations = (
        Migration(
            "30.failures",
            ("budgets",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM pragma_table_info('rearm_failures') WHERE name='brief'"
                )
            ),
            rekey,
        ),
    )
    return schema, migrations
