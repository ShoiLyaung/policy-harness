import json
from sqlite3 import Row

from ...kernel import (
    HarnessModule,
    LaneSpec,
    Migration,
    Registrar,
    SchemaFragment,
    Services,
    lane,
)
from ...ports import (
    AppliedProtection,
    CancelRegistered,
    Candidate,
    ClassifyFence,
    FailureRecorded,
    FenceMatch,
    FenceRow,
    HadNonControlDelivery,
    LegacyFence,
    NodeBlocked,
    PhaseByInvocation,
    ProcessedObservation,
    Query,
    ReadView,
    ReviewHold,
    WholeBodyFence,
)
from ...runtime import Key
from ...store.sqlite import Tx
from .inbox import Inbox
from .replay import InputSource, IntentAuthority

__all__ = ["module"]

ReviewCauses = Query[tuple[str, str, str], list[Row]]("review_causes", lambda db, k: [])
Inbound = Key[InputSource | None]("interrupts.inbound")
Intents = Key[IntentAuthority | None]("interrupts.intents")
Identities = Key[dict[str, str]]("interrupts.identities")
BaselineRules = Key[frozenset[str]]("interrupts.baseline_rules")
InboxHandle = Key[Inbox]("interrupts.handle")


def classify(db: ReadView, f: LegacyFence) -> FenceMatch:
    rows: list[FenceRow] = []
    for task, raw in db.rows(
        "SELECT task,payload FROM inbox WHERE kind='protection' AND uid=?", (f.cause,)
    ):
        scope = json.loads(raw)["scope"]
        if scope["body_id"] == f.body and f.rid in scope["resource_ids"]:
            rows.append((f.body, f.rid, "PROTECTION", f.cause, task, raw))
    matched = bool(rows)
    if f.rid == "*":
        for task, uid, raw in db.rows(
            "SELECT task,uid,payload FROM inbox WHERE kind='interrupt' AND json_extract(CAST(payload AS TEXT),'$.scope.body_id')=?",
            (f.body,),
        ):
            ref = json.loads(raw).get("protection_ref")
            if (ref or "baseline-event/" + uid) == f.cause:
                matched = True
                if not db.one(
                    "SELECT 1 FROM inbox WHERE kind='protection' AND task=? AND (? IS NULL OR uid=?) "
                    "AND json_extract(CAST(payload AS TEXT),'$.event_ref')=?",
                    (task, ref, ref, uid),
                ):
                    rows.append((f.body, "*", "BASELINE_EVENT", uid, None, None))
    return matched, tuple(rows)


def cancel_checkpoint(tx: Tx, event: CancelRegistered) -> None:
    tx.db.execute(
        "UPDATE resync_checkpoints SET state='CANCELED' WHERE task=? AND state='OPEN'",
        (event.task,),
    )


def causes(db: ReadView, scope: tuple[str, str, str]) -> list[Row]:
    return db.rows(
        "WITH causes AS (SELECT json_extract(CAST(payload AS TEXT),'$.cause') AS uid FROM task_events "
        "WHERE task=? AND kind='interrupt_fence' AND json_extract(CAST(payload AS TEXT),'$.invocation_id')=?) "
        "SELECT i.* FROM causes JOIN inbox i USING(uid) WHERE json_extract(CAST(i.payload AS TEXT),'$.scope.body_id')=?",
        scope,
    )


def review_hold(db: ReadView, c: Candidate) -> bool:
    task = c.task
    for a in db.rows(
        "SELECT a.inv,a.state,o.frozen FROM attempts a JOIN outbox o USING(inv) "
        "WHERE a.task=? AND a.rev=? AND a.node=? ORDER BY a.number DESC",
        (task["task"], task["rev"], c.node.id),
    ):
        phase = db.ask(PhaseByInvocation, a["inv"])
        if phase is None:
            continue
        if a["state"] != "BLOCKED" or not a["frozen"]:
            return False
        for cause in db.ask(ReviewCauses, (task["task"], a["inv"], task["body"])):
            msg = json.loads(cause["payload"])
            if (
                cause["kind"] == "protection"
                and db.ask(HadNonControlDelivery, a["inv"])
                and not db.one(
                    "SELECT 1 FROM inbox WHERE kind='interrupt' AND task=? AND uid=? "
                    "AND coalesce(json_extract(CAST(payload AS TEXT),'$.protection_ref'),?)=?",
                    (cause["task"], msg["event_ref"], cause["uid"], cause["uid"]),
                )
            ):
                return True
            if (
                cause["kind"] == "interrupt"
                and msg["interrupt"]["disposition"] == "CANCEL_AFFECTED"
                and any(
                    p["brief_id"] == phase["id"] and p["task_id"] == task["task"]
                    for p in msg["detection"]["phase_contexts"]
                )
                and not (
                    c.source is not None
                    and cause["processed"]
                    and db.ask(
                        FailureRecorded, (a["inv"], cause["uid"], cause["producer"])
                    )
                )
            ):
                return True
        break
    return False


def replay_indexes(tx: Tx) -> None:
    for sql in (
        "CREATE UNIQUE INDEX IF NOT EXISTS open_task_checkpoint ON resync_checkpoints(producer,boot,task) WHERE state='OPEN'",
        "DROP INDEX IF EXISTS open_checkpoint",
        "CREATE VIEW IF NOT EXISTS active_replay_segments AS\n SELECT producer,boot,baseline,processed,old_cursor FROM (\n   SELECT producer,boot,baseline,processed,old_cursor,\n          row_number() OVER(PARTITION BY producer,boot ORDER BY baseline DESC,processed DESC,id) AS rank\n   FROM resync_checkpoints\n ) WHERE rank=1",
    ):
        tx.db.execute(sql)


def bind_connection(registrar: Registrar) -> None:
    registrar.query(
        WholeBodyFence,
        lambda db, body: (
            db.one(
                "SELECT 1 FROM resource_fences WHERE body=? AND cause_type='BASELINE_EVENT'",
                (body,),
            )
            is not None
        ),
    )
    registrar.query(ClassifyFence, classify)
    registrar.query(ReviewHold, review_hold)
    registrar.query(ReviewCauses, causes)
    registrar.query(
        NodeBlocked,
        lambda db, k: (
            db.one("SELECT 1 FROM node_fences WHERE task=? AND rev=? AND node=?", k)
            is not None
        ),
    )
    registrar.query(
        ProcessedObservation,
        lambda db, k: db.one(
            "SELECT * FROM inbox WHERE task=? AND uid=? AND kind='observation' AND processed=1",
            k,
        ),
    )
    registrar.query(
        AppliedProtection,
        lambda db, k: (
            db.one(
                "SELECT 1 FROM inbox WHERE kind='protection' AND coalesce(json_extract(CAST(payload AS TEXT),'$.scope.task_id'),?)=? "
                "AND json_extract(CAST(payload AS TEXT),'$.scope.body_id')=? AND json_extract(CAST(payload AS TEXT),'$.event_ref')=? AND uid=?",
                (k[0], *k),
            )
            is not None
        ),
    )
    registrar.subscribe(CancelRegistered, 40, cancel_checkpoint)


def bind(services: Services, registrar: Registrar) -> None:
    source = services.bindings.get(Inbound, None)
    inputs = services.bindings.get(Intents, None)
    if source is None or inputs is None:
        raise ValueError("interrupts requires inbound and intent ports")
    inbox = Inbox(
        services,
        source,
        inputs,
        services.config.options.get(Identities, {}),
        baseline_rules=services.config.options.get(BaselineRules, frozenset()),
    )
    services.bindings.provide(InboxHandle, inbox)
    registrar.lanes.extend(
        (
            LaneSpec("interrupts.ingress", "ingress", 10, inbox.ingress),
            lane("interrupts.complete_gap", 120, inbox.complete_gap),
            lane("interrupts.reevaluate", 220, inbox.reevaluate),
        )
    )


def module() -> HarnessModule:
    schema = (
        SchemaFragment(
            "interrupts",
            ("core",),
            (
                """CREATE TABLE IF NOT EXISTS node_fences(task TEXT,rev INTEGER,node TEXT,event TEXT,disposition TEXT,
 PRIMARY KEY(task,rev,node,event))""",
                """CREATE TABLE IF NOT EXISTS inbox(producer TEXT,boot TEXT,seq INTEGER,task TEXT REFERENCES tasks,kind TEXT,uid TEXT,payload BLOB,processed INTEGER,
 PRIMARY KEY(producer,boot,seq))""",
                """CREATE TABLE IF NOT EXISTS producer_cursors(producer TEXT,boot TEXT,seq INTEGER,PRIMARY KEY(producer,boot))""",
                """CREATE TABLE IF NOT EXISTS resync_checkpoints(id TEXT PRIMARY KEY,task TEXT REFERENCES tasks,rev INTEGER,producer TEXT,boot TEXT,old_cursor INTEGER,
 baseline INTEGER,high_water INTEGER,processed INTEGER,state TEXT,evidence BLOB)""",
            ),
        ),
    )
    migrations = (
        Migration(
            "50.replay",
            ("interrupts",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM sqlite_master WHERE name='open_task_checkpoint'"
                )
                or not db.one(
                    "SELECT 1 FROM sqlite_master WHERE name='active_replay_segments'"
                )
                or db.one("SELECT 1 FROM sqlite_master WHERE name='open_checkpoint'")
                is not None
            ),
            replay_indexes,
        ),
    )
    return HarnessModule(
        "interrupts",
        40,
        schema,
        migrations=migrations,
        bind_connection=bind_connection,
        bind=bind,
    )
