"""Schema for the single active Core driver."""

import json
import sqlite3

RESOURCE_FENCES = """CREATE TABLE IF NOT EXISTS resource_fences(
 body TEXT, rid TEXT, cause_type TEXT NOT NULL, cause TEXT NOT NULL, task TEXT, receipt BLOB, due INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(body,rid,cause_type,cause))"""

REARM_FAILURES = """CREATE TABLE IF NOT EXISTS rearm_failures(
 event TEXT,brief TEXT NOT NULL,slot TEXT,task TEXT,rev INTEGER,node TEXT,inv TEXT,kind TEXT,failure TEXT,
 fp TEXT,missing BLOB,protection TEXT,at BLOB,publisher TEXT,digest TEXT,state TEXT,PRIMARY KEY(event,brief,slot))"""

DDL = f"""
CREATE TABLE IF NOT EXISTS schema_version(version INTEGER PRIMARY KEY CHECK(version=1));
INSERT OR IGNORE INTO schema_version VALUES(1);
CREATE TABLE IF NOT EXISTS tasks(
 task TEXT PRIMARY KEY, principal TEXT NOT NULL, rev INTEGER NOT NULL, state TEXT NOT NULL,
 intent BLOB NOT NULL, body TEXT NOT NULL, limits BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS client_requests(
 principal TEXT, op TEXT, key TEXT, digest TEXT NOT NULL, task TEXT REFERENCES tasks,
 PRIMARY KEY(principal,op,key));
CREATE TABLE IF NOT EXISTS goal_revisions(
 task TEXT REFERENCES tasks, rev INTEGER, intent BLOB NOT NULL, PRIMARY KEY(task,rev));
CREATE TABLE IF NOT EXISTS graphs(task TEXT, rev INTEGER, terminal TEXT, PRIMARY KEY(task,rev));
CREATE TABLE IF NOT EXISTS nodes(
 task TEXT, rev INTEGER, node TEXT, definition BLOB NOT NULL, state TEXT NOT NULL, gap BLOB,
 PRIMARY KEY(task,rev,node), FOREIGN KEY(task,rev) REFERENCES graphs);
CREATE TABLE IF NOT EXISTS attempts(
 inv TEXT PRIMARY KEY, task TEXT NOT NULL, rev INTEGER NOT NULL, node TEXT NOT NULL, number INTEGER NOT NULL,
 state TEXT NOT NULL, view TEXT NOT NULL DEFAULT 'CURRENT', admission TEXT, eid TEXT UNIQUE,
 poll_at INTEGER NOT NULL DEFAULT 0, latest INTEGER, verified INTEGER NOT NULL DEFAULT 0,
 body_version INTEGER NOT NULL DEFAULT 0,
 UNIQUE(task,rev,node,number), FOREIGN KEY(task,rev,node) REFERENCES nodes);
CREATE TABLE IF NOT EXISTS card_pins(digest TEXT PRIMARY KEY,card BLOB NOT NULL,closure BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS handoffs(body TEXT,profile TEXT,rid TEXT,controller INTEGER,generation INTEGER,token TEXT,source TEXT,
 PRIMARY KEY(body,profile,rid));
CREATE TABLE IF NOT EXISTS resume_checks(inv TEXT PRIMARY KEY REFERENCES attempts);
CREATE TABLE IF NOT EXISTS outbox(inv TEXT PRIMARY KEY REFERENCES attempts, key TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL, frozen INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS briefs(inv TEXT PRIMARY KEY REFERENCES attempts, id TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL, due INTEGER NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS brief_deliveries(seq INTEGER PRIMARY KEY AUTOINCREMENT,
 inv TEXT REFERENCES attempts, message BLOB, pending INTEGER NOT NULL DEFAULT 0,
 retry_at INTEGER NOT NULL DEFAULT 0, retry_clock TEXT);
CREATE TABLE IF NOT EXISTS mutation_requests(
 op TEXT, key TEXT, inv TEXT UNIQUE, payload BLOB NOT NULL, PRIMARY KEY(op,key));
CREATE TABLE IF NOT EXISTS cancel_intents(inv TEXT PRIMARY KEY REFERENCES attempts,key TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL,state TEXT NOT NULL,due INTEGER NOT NULL,suppressed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS execution_revisions(eid TEXT, revision INTEGER, payload BLOB NOT NULL,
 PRIMARY KEY(eid,revision));
CREATE TABLE IF NOT EXISTS body_snapshots(inv TEXT PRIMARY KEY REFERENCES attempts, payload BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS observations(task TEXT, rev INTEGER, id TEXT, payload BLOB NOT NULL,
 PRIMARY KEY(task,rev,id));
CREATE TABLE IF NOT EXISTS node_fences(task TEXT,rev INTEGER,node TEXT,event TEXT,disposition TEXT,
 PRIMARY KEY(task,rev,node,event));
{RESOURCE_FENCES};
CREATE TABLE IF NOT EXISTS verifications(id TEXT PRIMARY KEY, task TEXT, rev INTEGER, subject TEXT, payload BLOB);
CREATE TABLE IF NOT EXISTS inbox(producer TEXT,boot TEXT,seq INTEGER,task TEXT REFERENCES tasks,kind TEXT,uid TEXT,payload BLOB,processed INTEGER,
 PRIMARY KEY(producer,boot,seq));
CREATE TABLE IF NOT EXISTS producer_cursors(producer TEXT,boot TEXT,seq INTEGER,PRIMARY KEY(producer,boot));
CREATE TABLE IF NOT EXISTS resync_checkpoints(id TEXT PRIMARY KEY,task TEXT REFERENCES tasks,rev INTEGER,producer TEXT,boot TEXT,old_cursor INTEGER,
 baseline INTEGER,high_water INTEGER,processed INTEGER,state TEXT,evidence BLOB);
CREATE UNIQUE INDEX IF NOT EXISTS open_task_checkpoint ON resync_checkpoints(producer,boot,task) WHERE state='OPEN';
DROP INDEX IF EXISTS open_checkpoint;
CREATE VIEW IF NOT EXISTS active_replay_segments AS
 SELECT producer,boot,baseline,processed,old_cursor FROM (
   SELECT producer,boot,baseline,processed,old_cursor,
          row_number() OVER(PARTITION BY producer,boot ORDER BY baseline DESC,processed DESC,id) AS rank
   FROM resync_checkpoints
 ) WHERE rank=1;

CREATE TABLE IF NOT EXISTS clearances(eid TEXT,fault TEXT,rid TEXT,controller INTEGER,protection INTEGER,record TEXT,
 PRIMARY KEY(eid,fault,rid,controller,protection));
CREATE TABLE IF NOT EXISTS retry_budgets(task TEXT,node TEXT,kind TEXT,failure TEXT,used INTEGER NOT NULL CHECK(used>=0),
 PRIMARY KEY(task,node,kind,failure));
{REARM_FAILURES};
CREATE TABLE IF NOT EXISTS condition_changes(observation TEXT PRIMARY KEY,producer TEXT,boot TEXT,seq INTEGER,witness BLOB,UNIQUE(producer,boot,seq));
CREATE TABLE IF NOT EXISTS task_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT, kind TEXT, payload BLOB);
CREATE INDEX IF NOT EXISTS task_event_page ON task_events(task,seq);
CREATE TABLE IF NOT EXISTS trace(seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT, kind TEXT, payload BLOB);
CREATE TABLE IF NOT EXISTS id_allocations(n INTEGER PRIMARY KEY, id TEXT UNIQUE);
"""


def rekey_records(db: sqlite3.Connection) -> None:
    """Rekey existing failure and fence rows from their recorded brief or receipt."""
    db.execute("BEGIN IMMEDIATE")
    try:
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('brief_deliveries') WHERE name='pending'"
        ).fetchone():
            db.execute(
                "ALTER TABLE brief_deliveries ADD COLUMN pending INTEGER NOT NULL DEFAULT 0"
            )
            # An old control may have committed just before the process lost its push.
            db.execute(
                "UPDATE brief_deliveries SET pending=1 WHERE seq IN ("
                "SELECT max(d.seq) FROM brief_deliveries d JOIN briefs b USING(inv) "
                "WHERE b.state='ENDED' GROUP BY d.inv)"
            )
        db.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS pending_control ON brief_deliveries(inv) WHERE pending=1"
        )
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('brief_deliveries') WHERE name='retry_at'"
        ).fetchone():
            db.execute(
                "ALTER TABLE brief_deliveries ADD COLUMN retry_at INTEGER NOT NULL DEFAULT 0"
            )
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('brief_deliveries') WHERE name='retry_clock'"
        ).fetchone():
            db.execute("ALTER TABLE brief_deliveries ADD COLUMN retry_clock TEXT")
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('attempts') WHERE name='body_version'"
        ).fetchone():
            db.execute(
                "ALTER TABLE attempts ADD COLUMN body_version INTEGER NOT NULL DEFAULT 0"
            )
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('rearm_failures') WHERE name='brief'"
        ).fetchone():
            db.execute("ALTER TABLE rearm_failures RENAME TO old_failures")
            db.execute(REARM_FAILURES)
            db.execute(
                "INSERT INTO rearm_failures(event,slot,task,rev,node,inv,kind,failure,fp,missing,protection,at,publisher,digest,state,brief) "
                "SELECT f.*,(SELECT id FROM briefs WHERE inv=f.inv) FROM old_failures f"
            )
            db.execute("DROP TABLE old_failures")
        if not db.execute(
            "SELECT 1 FROM pragma_table_info('resource_fences') WHERE name='cause_type'"
        ).fetchone():
            db.execute("ALTER TABLE resource_fences RENAME TO old_fences")
            db.execute(RESOURCE_FENCES)
            for body, rid, cause in db.execute("SELECT body,rid,cause FROM old_fences"):
                matched = False
                if db.execute(
                    "SELECT 1 FROM attempts a JOIN tasks t USING(task) WHERE a.eid=? AND t.body=?",
                    (cause, body),
                ).fetchone():
                    db.execute(
                        "INSERT INTO resource_fences(body,rid,cause_type,cause) VALUES(?,?,'EXECUTION',?)",
                        (body, rid, cause),
                    )
                    matched = True
                for task, raw in db.execute(
                    "SELECT task,payload FROM inbox WHERE kind='protection' AND uid=?",
                    (cause,),
                ):
                    scope = json.loads(raw)["scope"]
                    if scope["body_id"] == body and rid in scope["resource_ids"]:
                        db.execute(
                            "INSERT OR IGNORE INTO resource_fences(body,rid,cause_type,cause,task,receipt) "
                            "VALUES(?,?,'PROTECTION',?,?,?)",
                            (body, rid, cause, task, raw),
                        )
                        matched = True
                if rid == "*":
                    events = db.execute(
                        "SELECT task,uid,payload FROM inbox WHERE kind='interrupt' "
                        "AND json_extract(CAST(payload AS TEXT),'$.scope.body_id')=?",
                        (body,),
                    )
                    for task, event_id, raw in events:
                        event = json.loads(raw)
                        ref = event.get("protection_ref")
                        if (ref or "baseline-event/" + event_id) != cause:
                            continue
                        matched = True
                        receipt = db.execute(
                            "SELECT 1 FROM inbox WHERE kind='protection' AND task=? AND (? IS NULL OR uid=?) "
                            "AND json_extract(CAST(payload AS TEXT),'$.event_ref')=?",
                            (task, ref, ref, event_id),
                        ).fetchone()
                        if not receipt:
                            db.execute(
                                "INSERT OR IGNORE INTO resource_fences(body,rid,cause_type,cause) "
                                "VALUES(?,'*','BASELINE_EVENT',?)",
                                (body, event_id),
                            )
                if not matched:
                    # Preserve a fence whose original issuer cannot be determined.
                    kind = "UNKNOWN_BODY" if rid == "*" else "UNKNOWN_RESOURCE"
                    db.execute(
                        "INSERT INTO resource_fences(body,rid,cause_type,cause) VALUES(?,?,?,?)",
                        (body, rid, kind, cause),
                    )
            db.execute("DROP TABLE old_fences")
        db.commit()
    finally:
        if db.in_transaction:
            db.rollback()
