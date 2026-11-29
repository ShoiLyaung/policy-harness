"""Schema for the single active Core driver."""

DDL = """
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
 inv TEXT REFERENCES attempts, message BLOB);
CREATE TABLE IF NOT EXISTS cancel_intents(inv TEXT PRIMARY KEY REFERENCES attempts,key TEXT UNIQUE NOT NULL,
 payload BLOB NOT NULL,state TEXT NOT NULL,due INTEGER NOT NULL,suppressed INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS execution_revisions(eid TEXT, revision INTEGER, payload BLOB NOT NULL,
 PRIMARY KEY(eid,revision));
CREATE TABLE IF NOT EXISTS body_snapshots(inv TEXT PRIMARY KEY REFERENCES attempts, payload BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS observations(task TEXT, rev INTEGER, id TEXT, payload BLOB NOT NULL,
 PRIMARY KEY(task,rev,id));
CREATE TABLE IF NOT EXISTS node_fences(task TEXT,rev INTEGER,node TEXT,event TEXT,disposition TEXT,
 PRIMARY KEY(task,rev,node,event));
CREATE TABLE IF NOT EXISTS resource_fences(body TEXT, rid TEXT, cause TEXT, PRIMARY KEY(body,rid,cause));
CREATE TABLE IF NOT EXISTS verifications(id TEXT PRIMARY KEY, task TEXT, rev INTEGER, subject TEXT, payload BLOB);
CREATE TABLE IF NOT EXISTS inbox(producer TEXT,boot TEXT,seq INTEGER,task TEXT REFERENCES tasks,kind TEXT,uid TEXT,payload BLOB,processed INTEGER,
 PRIMARY KEY(producer,boot,seq));
CREATE TABLE IF NOT EXISTS producer_cursors(producer TEXT,boot TEXT,seq INTEGER,PRIMARY KEY(producer,boot));
CREATE TABLE IF NOT EXISTS resync_checkpoints(id TEXT PRIMARY KEY,task TEXT REFERENCES tasks,rev INTEGER,producer TEXT,boot TEXT,old_cursor INTEGER,
 baseline INTEGER,high_water INTEGER,processed INTEGER,state TEXT,evidence BLOB);
CREATE UNIQUE INDEX IF NOT EXISTS open_checkpoint ON resync_checkpoints(producer,boot) WHERE state='OPEN';
CREATE TABLE IF NOT EXISTS clearances(eid TEXT,fault TEXT,rid TEXT,controller INTEGER,protection INTEGER,record TEXT,
 PRIMARY KEY(eid,fault,rid,controller,protection));
CREATE TABLE IF NOT EXISTS retry_budgets(task TEXT,node TEXT,kind TEXT,failure TEXT,used INTEGER NOT NULL CHECK(used>=0),
 PRIMARY KEY(task,node,kind,failure));
CREATE TABLE IF NOT EXISTS rearm_failures(event TEXT,slot TEXT,task TEXT,rev INTEGER,node TEXT,inv TEXT,kind TEXT,failure TEXT,
 fp TEXT,missing BLOB,protection TEXT,at BLOB,publisher TEXT,digest TEXT,state TEXT,PRIMARY KEY(event,slot));
CREATE TABLE IF NOT EXISTS condition_changes(observation TEXT PRIMARY KEY,producer TEXT,boot TEXT,seq INTEGER,witness BLOB,UNIQUE(producer,boot,seq));
CREATE TABLE IF NOT EXISTS task_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT, kind TEXT, payload BLOB);
CREATE INDEX IF NOT EXISTS task_event_page ON task_events(task,seq);
CREATE TABLE IF NOT EXISTS trace(seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT, kind TEXT, payload BLOB);
CREATE TABLE IF NOT EXISTS id_allocations(n INTEGER PRIMARY KEY, id TEXT UNIQUE);
"""
