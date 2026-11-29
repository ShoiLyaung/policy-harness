DDL = """
CREATE TABLE IF NOT EXISTS schema_version(version INTEGER PRIMARY KEY CHECK(version=1));
INSERT OR IGNORE INTO schema_version VALUES(1);
CREATE TABLE IF NOT EXISTS tasks(
 id TEXT PRIMARY KEY, principal TEXT NOT NULL, intent BLOB NOT NULL, revision INTEGER NOT NULL,
 state TEXT NOT NULL, graph BLOB, gap BLOB);
CREATE TABLE IF NOT EXISTS client_requests(
 principal TEXT, operation TEXT, key TEXT, digest TEXT NOT NULL, task TEXT REFERENCES tasks,
 PRIMARY KEY(principal,operation,key));
CREATE TABLE IF NOT EXISTS goal_revisions(task TEXT REFERENCES tasks,rev INTEGER,intent BLOB NOT NULL,PRIMARY KEY(task,rev));
CREATE TABLE IF NOT EXISTS graphs(task TEXT REFERENCES tasks,rev INTEGER,graph BLOB NOT NULL,PRIMARY KEY(task,rev));
CREATE TABLE IF NOT EXISTS body_snapshots(seq INTEGER PRIMARY KEY,inv TEXT REFERENCES attempts,evidence BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS nodes(
 task TEXT REFERENCES tasks, rev INTEGER, node TEXT, state TEXT NOT NULL,
 PRIMARY KEY(task,rev,node));
CREATE TABLE IF NOT EXISTS attempts(
 inv TEXT PRIMARY KEY, key TEXT UNIQUE NOT NULL, task TEXT REFERENCES tasks, rev INTEGER,
 node TEXT, number INTEGER, state TEXT NOT NULL, execution TEXT UNIQUE, invocation BLOB NOT NULL,
 brief BLOB NOT NULL, latest BLOB, UNIQUE(task,rev,node,number));
CREATE INDEX IF NOT EXISTS attempts_by_state ON attempts(state);
CREATE TABLE IF NOT EXISTS execution_revisions(
 execution TEXT, rev INTEGER, ledger BLOB NOT NULL, PRIMARY KEY(execution,rev));
CREATE TABLE IF NOT EXISTS verifications(
 id TEXT PRIMARY KEY, task TEXT REFERENCES tasks, rev INTEGER, subject TEXT, doc BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS task_events(
 offset INTEGER PRIMARY KEY, task TEXT REFERENCES tasks, kind TEXT, data BLOB);
CREATE INDEX IF NOT EXISTS events_by_task ON task_events(task,offset);
CREATE TABLE IF NOT EXISTS briefs(inv TEXT PRIMARY KEY REFERENCES attempts, due INTEGER, closed INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS mutation_requests(operation TEXT,key TEXT,inv TEXT UNIQUE,digest TEXT NOT NULL,body BLOB NOT NULL,PRIMARY KEY(operation,key));
CREATE TABLE IF NOT EXISTS admission_reads(seq INTEGER PRIMARY KEY,inv TEXT REFERENCES attempts,operation TEXT,payload BLOB);
CREATE TABLE IF NOT EXISTS pending_execution_reads(inv TEXT PRIMARY KEY REFERENCES attempts);
CREATE TABLE IF NOT EXISTS read_schedule(inv TEXT PRIMARY KEY REFERENCES attempts,due INTEGER NOT NULL,backoff INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS cancel_intents(key TEXT PRIMARY KEY,inv TEXT REFERENCES attempts,cause TEXT,
 state TEXT NOT NULL,due INTEGER NOT NULL DEFAULT 0,suppressed INTEGER DEFAULT 0,backoff INTEGER NOT NULL DEFAULT 0, UNIQUE(inv,cause));
CREATE TABLE IF NOT EXISTS producer_cursors(producer TEXT,boot TEXT,cursor INTEGER,PRIMARY KEY(producer,boot));
CREATE TABLE IF NOT EXISTS inbox(producer TEXT,boot TEXT,seq INTEGER,task TEXT REFERENCES tasks,kind TEXT,payload BLOB,
 processed INTEGER NOT NULL,PRIMARY KEY(producer,boot,seq));
CREATE TABLE IF NOT EXISTS resync_checkpoints(task TEXT REFERENCES tasks,rev INTEGER,producer TEXT,boot TEXT,old_cursor INTEGER,
 baseline INTEGER,processed INTEGER,high INTEGER,cause TEXT,active INTEGER NOT NULL DEFAULT 0,evidence BLOB,PRIMARY KEY(task,rev));
CREATE TABLE IF NOT EXISTS baseline_holds(body TEXT,event TEXT,protection TEXT,PRIMARY KEY(body,event));
CREATE TABLE IF NOT EXISTS resource_fences(body TEXT,resource TEXT,cause TEXT,inv TEXT REFERENCES attempts,PRIMARY KEY(body,resource,cause));
CREATE TABLE IF NOT EXISTS producer_sequences(producer TEXT,boot TEXT,sequence INTEGER NOT NULL,PRIMARY KEY(producer,boot));
CREATE TABLE IF NOT EXISTS control_outbox(inv TEXT PRIMARY KEY REFERENCES attempts,message_id TEXT UNIQUE NOT NULL,
 operation TEXT NOT NULL,payload BLOB NOT NULL,delivered INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS brief_controls(inv TEXT PRIMARY KEY REFERENCES attempts,operation TEXT);
CREATE TABLE IF NOT EXISTS task_fences(task TEXT REFERENCES tasks,rev INTEGER,cause TEXT,PRIMARY KEY(task,rev,cause));
CREATE TABLE IF NOT EXISTS protection_receipts(id TEXT PRIMARY KEY,event TEXT,task TEXT REFERENCES tasks,payload BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS retry_budgets(task TEXT REFERENCES tasks,node TEXT,kind TEXT,failure TEXT,used INTEGER NOT NULL,
 PRIMARY KEY(task,node,kind,failure));
CREATE TABLE IF NOT EXISTS condition_changes(observation TEXT PRIMARY KEY,producer TEXT,boot TEXT,seq INTEGER,current TEXT,
 UNIQUE(producer,boot,seq));
CREATE TABLE IF NOT EXISTS id_allocations(id TEXT PRIMARY KEY);
"""
