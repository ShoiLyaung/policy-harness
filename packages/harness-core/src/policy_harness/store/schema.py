from __future__ import annotations

from typing import TYPE_CHECKING

from ..kernel import HarnessModule, Migration, OpenHook, Registrar, SchemaFragment
from ..ports import ClassifyFence, LegacyFence

if TYPE_CHECKING:
    from .sqlite import Tx


RESOURCE_FENCES = """CREATE TABLE IF NOT EXISTS resource_fences(
 body TEXT, rid TEXT, cause_type TEXT NOT NULL, cause TEXT NOT NULL, task TEXT, receipt BLOB, due INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(body,rid,cause_type,cause))"""

DDL = SchemaFragment(
    "core",
    (),
    (
        """CREATE TABLE IF NOT EXISTS schema_version(version INTEGER PRIMARY KEY CHECK(version=1))""",
        """INSERT OR IGNORE INTO schema_version VALUES(1)""",
        """CREATE TABLE IF NOT EXISTS tasks(
 task TEXT PRIMARY KEY, principal TEXT NOT NULL, rev INTEGER NOT NULL, state TEXT NOT NULL,
 intent BLOB NOT NULL, body TEXT NOT NULL, limits BLOB NOT NULL, reason TEXT)""",
        """CREATE TABLE IF NOT EXISTS client_requests(
 principal TEXT, op TEXT, key TEXT, digest TEXT NOT NULL, task TEXT REFERENCES tasks,
 PRIMARY KEY(principal,op,key))""",
        """CREATE TABLE IF NOT EXISTS goal_revisions(
 task TEXT REFERENCES tasks, rev INTEGER, intent BLOB NOT NULL, PRIMARY KEY(task,rev))""",
        """CREATE TABLE IF NOT EXISTS graphs(task TEXT, rev INTEGER, terminal TEXT, PRIMARY KEY(task,rev))""",
        """CREATE TABLE IF NOT EXISTS nodes(
 task TEXT, rev INTEGER, node TEXT, definition BLOB NOT NULL, state TEXT NOT NULL, gap BLOB,
 PRIMARY KEY(task,rev,node), FOREIGN KEY(task,rev) REFERENCES graphs)""",
        """CREATE TABLE IF NOT EXISTS attempts(
 inv TEXT PRIMARY KEY, task TEXT NOT NULL, rev INTEGER NOT NULL, node TEXT NOT NULL, number INTEGER NOT NULL,
 state TEXT NOT NULL, view TEXT NOT NULL DEFAULT 'CURRENT', admission TEXT, eid TEXT UNIQUE,
 poll_at INTEGER NOT NULL DEFAULT 0, latest INTEGER, verified INTEGER NOT NULL DEFAULT 0,
 body_version INTEGER NOT NULL DEFAULT 0, reverifies INTEGER NOT NULL DEFAULT 0,
 UNIQUE(task,rev,node,number), FOREIGN KEY(task,rev,node) REFERENCES nodes)""",
        """CREATE TABLE IF NOT EXISTS card_pins(digest TEXT PRIMARY KEY,card BLOB NOT NULL,closure BLOB NOT NULL)""",
        """CREATE TABLE IF NOT EXISTS resume_checks(inv TEXT PRIMARY KEY REFERENCES attempts)""",
        """CREATE TABLE IF NOT EXISTS outbox(inv TEXT PRIMARY KEY REFERENCES attempts, key TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL, frozen INTEGER NOT NULL DEFAULT 0)""",
        """CREATE TABLE IF NOT EXISTS mutation_requests(
 op TEXT, key TEXT, inv TEXT UNIQUE, payload BLOB NOT NULL, PRIMARY KEY(op,key))""",
        """CREATE TABLE IF NOT EXISTS execution_revisions(eid TEXT, revision INTEGER, payload BLOB NOT NULL,
 PRIMARY KEY(eid,revision))""",
        """CREATE TABLE IF NOT EXISTS body_snapshots(inv TEXT PRIMARY KEY REFERENCES attempts, payload BLOB NOT NULL)""",
        """CREATE TABLE IF NOT EXISTS observations(task TEXT, rev INTEGER, id TEXT, payload BLOB NOT NULL,
 PRIMARY KEY(task,rev,id))""",
        """CREATE TABLE IF NOT EXISTS replans(task TEXT REFERENCES tasks,from_rev INTEGER,to_rev INTEGER NOT NULL,
 cause BLOB NOT NULL,at INTEGER NOT NULL,PRIMARY KEY(task,from_rev))""",
        RESOURCE_FENCES,
        """CREATE TABLE IF NOT EXISTS verifications(id TEXT PRIMARY KEY, task TEXT, rev INTEGER, subject TEXT, payload BLOB)""",
        """CREATE TABLE IF NOT EXISTS task_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT, kind TEXT, payload BLOB)""",
        """CREATE INDEX IF NOT EXISTS task_event_page ON task_events(task,seq)""",
        """CREATE TABLE IF NOT EXISTS trace(seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT, kind TEXT, payload BLOB)""",
        """CREATE TABLE IF NOT EXISTS id_allocations(n INTEGER PRIMARY KEY, id TEXT UNIQUE)""",
    ),
)


CANCEL_REQUESTS = SchemaFragment(
    "core.cancel",
    ("core",),
    (
        """CREATE TABLE IF NOT EXISTS cancel_intents(inv TEXT PRIMARY KEY REFERENCES attempts,key TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL,state TEXT NOT NULL,due INTEGER NOT NULL,suppressed INTEGER NOT NULL DEFAULT 0,
 eid TEXT NOT NULL,requested_at INTEGER,receipt BLOB)""",
    ),
)


def rekey_fences(tx: Tx) -> None:
    tx.db.execute("ALTER TABLE resource_fences RENAME TO old_fences")
    tx.db.execute(RESOURCE_FENCES)
    for body, rid, cause in tx.rows("SELECT body,rid,cause FROM old_fences"):
        matched, rows = tx.ask(ClassifyFence, LegacyFence(body, rid, cause))
        if not matched:
            kind = "UNKNOWN_BODY" if rid == "*" else "UNKNOWN_RESOURCE"
            rows = ((body, rid, kind, cause, None, None),)
        tx.db.executemany(
            "INSERT OR IGNORE INTO resource_fences(body,rid,cause_type,cause,task,receipt) VALUES(?,?,?,?,?,?)",
            rows,
        )
    tx.db.execute("DROP TABLE old_fences")


def body_version(tx: Tx) -> None:
    tx.db.execute(
        "ALTER TABLE attempts ADD COLUMN body_version INTEGER NOT NULL DEFAULT 0"
    )


def upgrade_cancel(tx: Tx) -> None:
    tx.db.execute("ALTER TABLE cancel_intents ADD COLUMN eid TEXT")
    tx.db.execute("ALTER TABLE cancel_intents ADD COLUMN requested_at INTEGER")
    tx.db.execute("ALTER TABLE cancel_intents ADD COLUMN receipt BLOB")
    tx.db.execute(
        "UPDATE cancel_intents SET eid=(SELECT eid FROM attempts WHERE attempts.inv=cancel_intents.inv)"
    )


def upgrade_progress(tx: Tx) -> None:
    tx.db.execute(
        "ALTER TABLE attempts ADD COLUMN reverifies INTEGER NOT NULL DEFAULT 0"
    )
    tx.db.execute("ALTER TABLE tasks ADD COLUMN reason TEXT")


def repair_active(tx: Tx) -> None:
    for task, inv in tx.db.execute(
        "SELECT t.task,a.inv FROM tasks t JOIN attempts a USING(task,rev) JOIN outbox o USING(inv) "
        "WHERE t.state='ACTIVE' AND a.state='FROZEN' AND a.eid IS NULL AND o.frozen=1"
    ).fetchall():
        tx.withdraw_frozen(task, inv=inv)


def repair_progress(tx: Tx) -> None:
    for task, rev, node in tx.db.execute(
        "SELECT t.task,t.rev,g.terminal FROM tasks t JOIN graphs g USING(task,rev) "
        "WHERE t.state='SUCCESS' AND (SELECT state FROM attempts a WHERE (a.task,a.rev,a.node)="
        "(t.task,t.rev,g.terminal) ORDER BY number DESC LIMIT 1)='ABSENT' "
        "AND NOT EXISTS(SELECT 1 FROM verifications v WHERE v.task=t.task AND v.rev=t.rev AND v.subject=t.task "
        "AND json_extract(CAST(v.payload AS TEXT),'$.subject_ref.kind')='TASK_REVISION' "
        "AND json_extract(CAST(v.payload AS TEXT),'$.verdict')='SUCCESS')"
    ).fetchall():
        tx.db.execute("UPDATE tasks SET state='ACTIVE' WHERE task=?", (task,))
        tx.db.execute(
            "UPDATE nodes SET state='REOBSERVE' WHERE task=? AND rev=? AND node=?",
            (task, rev, node),
        )


def repair_fenced_executions(tx: Tx) -> None:
    for inv, eid in tx.rows(
        "SELECT a.inv,a.eid FROM attempts a JOIN outbox o USING(inv) LEFT JOIN cancel_intents i USING(inv) "
        "WHERE o.frozen=1 AND a.eid IS NOT NULL AND i.inv IS NULL "
        "AND a.state IN ('CREATE_POSSIBLY_SENT','RECONCILING','DISPATCHED') ORDER BY a.rowid"
    ):
        tx.ensure_cancel(inv, eid)


def restart_ledger(tx: Tx) -> None:
    tx.db.execute("DELETE FROM resume_checks")
    tx.db.execute(
        "INSERT INTO resume_checks SELECT inv FROM attempts WHERE state IN ('CREATE_POSSIBLY_SENT','RECONCILING','DISPATCHED')"
    )
    tx.db.execute(
        "UPDATE attempts SET state='RECONCILING',view='RECONCILING',poll_at=0 WHERE eid IS NULL AND inv IN (SELECT inv FROM resume_checks)"
    )
    tx.db.execute(
        "UPDATE attempts SET state='DISPATCHED',view='UNKNOWN',poll_at=0 "
        "WHERE eid IS NOT NULL AND inv IN (SELECT inv FROM resume_checks)"
    )


def bind_connection(registrar: Registrar) -> None:
    registrar.on_open.append(OpenHook("driver_start", 81, repair_fenced_executions))
    registrar.on_open.append(OpenHook("connection", 61, repair_active))
    registrar.on_open.append(OpenHook("connection", 80, repair_progress))
    registrar.on_open.append(
        OpenHook("driver_start", 100, restart_ledger, group="restart_ledger")
    )


def core_schema() -> HarnessModule:
    schema = (DDL, CANCEL_REQUESTS)
    migrations = (
        Migration(
            "core.cancel_requests",
            ("core.cancel",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM pragma_table_info('cancel_intents') WHERE name='eid'"
                )
            ),
            upgrade_cancel,
        ),
        Migration(
            "core.replans",
            ("core",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM pragma_table_info('attempts') WHERE name='reverifies'"
                )
            ),
            upgrade_progress,
        ),
        Migration(
            "10.body_version",
            ("core",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM pragma_table_info('attempts') WHERE name='body_version'"
                )
            ),
            body_version,
        ),
        Migration(
            "40.resource_fences",
            ("core",),
            lambda db: (
                not db.one(
                    "SELECT 1 FROM pragma_table_info('resource_fences') WHERE name='cause_type'"
                )
            ),
            rekey_fences,
        ),
    )
    return HarnessModule(
        "core", 0, schema, migrations=migrations, bind_connection=bind_connection
    )
