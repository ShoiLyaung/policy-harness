import json
import sqlite3
from collections.abc import Callable

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .briefs import BriefScheduler
from .canonical import jcs_bytes, sha256_digest
from .context import ContextSource
from .contracts.errors import LocalContractError
from .contracts.operations import Correlation, Valid
from .evidence import clearance_for, historical_join
from .model import Blocked, Truth, Wire, stamp, timestamp
from .plan import PlanGraph, PlanNode
from .reconcile import Reconciler
from .resolver import Resolver
from .runtime import Clock, definitely_before, is_fresh
from .s1.client import CoreExecutionClient, Execution
from .store import Store
from .verifier import Verifier


class Executor:
    def __init__(
        self,
        store: Store,
        client: CoreExecutionClient,
        resolver: Resolver,
        briefs: BriefScheduler,
        world: ContextSource,
        clock: Clock,
    ) -> None:
        self.store, self.client, self.resolver = store, client, resolver
        self.briefs, self.world, self.clock = briefs, world, clock
        self.authority: dict[str, Ed25519PublicKey] = {}
        self.drain_inbox: Callable[[], bool] | None = None
        self.verifier = Verifier(clock)
        self.reconciler = Reconciler(store, client, clock)
        self.crash: Callable[[str], None] = lambda point: None

    def rejected(self, row: sqlite3.Row) -> None:
        task = self.store.task(row["task"])
        with self.store.transaction():
            identity = self.store.new("verify")
            doc = {
                "protocol_version": "1.0.0",
                "verification_id": identity,
                "task_id": task["id"],
                "goal_revision": row["rev"],
                "subject_ref": {"kind": "INVOCATION", "id": row["inv"]},
                "evaluated_at": timestamp(self.clock),
                "verifier_ref": {"id": "core", "version": "1"},
                "checks": {
                    "accepted": "FALSE",
                    "terminated": "UNKNOWN",
                    "effect_holds": "UNKNOWN",
                    "intent_satisfied": "UNKNOWN",
                },
                "predicates": [],
                "verdict": "FAILED",
            }
            self.resolver.registry.contracts.validate(
                "./schemas/verification.schema.json", doc
            )
            self.store.db.execute(
                "INSERT INTO verifications VALUES(?,?,?,?,?)",
                (identity, task["id"], row["rev"], row["inv"], jcs_bytes(doc)),
            )
            self.store.event(task["id"], "verification", doc)
            self.store.db.execute(
                "UPDATE tasks SET state='FAILED' WHERE id=? AND revision=? AND state='ACTIVE'",
                (task["id"], row["rev"]),
            )
            self.store.queue_control(row["inv"], "END")

    def tokens(self, task: Wire) -> dict[str, str]:
        tokens: dict[str, str] = {}
        for row in self.store.db.execute(
            """SELECT latest FROM attempts WHERE task=? AND state IN ('CLOSED','RECONCILED') AND latest IS NOT NULL
                    ORDER BY rowid""",
            (task["id"],),
        ):
            for d in json.loads(row[0])["result"]["resource_dispositions"]:
                rid = d["resource_id"]
                tokens.pop(rid, None)
                if d["disposition"] == "MAINTAINED":
                    tokens[rid] = d["maintained_token"]
        return tokens

    def branch_guard(self, task: Wire, node: PlanNode) -> Truth:
        if not node.when:
            return "TRUE"
        obs = self.world.observe(task, node.when)
        if obs is None or obs.revision != task["revision"]:
            return "UNKNOWN"
        return self.verifier.effect_holds(task, node.when, obs)

    def prepare(
        self,
        task: Wire,
        node: PlanNode,
        *,
        authorize_retry: Callable[[], None] | None = None,
    ) -> None:
        bound = self.resolver.resolve(
            task, node, self.world.snapshot(task), self.tokens(task)
        )
        self.check_fences(bound.fields)
        with self.store.transaction():
            if authorize_retry:
                prior = self.store.task(task["id"])
                if prior["revision"] != task["revision"] or prior["state"] not in (
                    "REPLAN_REQUIRED",
                    "FENCED",
                ):
                    raise Blocked("BLOCKED", "retry authorization expired")
                authorize_retry()
            current = self.store.task(task["id"])
            if (current["revision"], current["state"]) != (task["revision"], "ACTIVE"):
                return
            if not self.store.db.execute(
                "UPDATE nodes SET state='ACTIVE' WHERE task=? AND rev=? AND node=? AND state='READY'",
                (task["id"], task["revision"], node.id),
            ).rowcount:
                return
            inv = bound.fields.copy()
            issued = timestamp(self.clock)
            number = self.store.db.execute(
                "SELECT COUNT(*)+1 FROM attempts WHERE task=? AND rev=? AND node=?",
                (task["id"], task["revision"], node.id),
            ).fetchone()[0]
            inv.update(
                invocation_id=self.store.new("inv"),
                idempotency_key=self.store.new("create"),
                attempt=number,
                issued_at=issued,
                start_deadline={
                    **issued,
                    "t": issued["t"] + inv["timeout"]["start_within_ms"] * 1_000_000,
                },
            )
            try:
                self.resolver.registry.contracts.validate(
                    "./schemas/invocation.schema.json", inv
                )
                brief = self.briefs.bind(inv, bound.card, self.store.new("brief"), 0)
            except LocalContractError as exc:
                raise Blocked(
                    "BLOCKED",
                    "invalid bound invocation or phase brief",
                    node.capability,
                ) from exc
            self.store.db.execute(
                """INSERT INTO attempts(inv,key,task,rev,node,number,state,invocation,brief)
                VALUES(?,?,?,?,?,?,'FROZEN',?,?)""",
                (
                    inv["invocation_id"],
                    inv["idempotency_key"],
                    task["id"],
                    task["revision"],
                    node.id,
                    number,
                    jcs_bytes(inv),
                    jcs_bytes(brief),
                ),
            )
            self.store.db.execute(
                "INSERT INTO briefs(inv,due) VALUES(?,?)",
                (inv["invocation_id"], issued["t"] + self.briefs.period_ns),
            )
            self.store.event(
                task["id"],
                "attempt_frozen",
                {"invocation": inv, "brief_id": brief["brief_id"]},
            )

            self.crash("before_freeze_commit")
        self.crash("after_freeze_commit")

    def check_fences(self, inv: Wire) -> None:
        fenced = {
            r[0]
            for r in self.store.db.execute(
                "SELECT resource FROM resource_fences WHERE body=?",
                (inv["body_ref"]["body_id"],),
            )
        }
        if fenced.intersection(b["resource_id"] for b in inv["bindings"]):
            raise Blocked(
                "QUARANTINED", "resource awaiting independent recovery clearance"
            )

    def block(self, task: Wire, gap: Wire) -> None:
        with self.store.transaction():
            self._block_in_transaction(task["id"], task["revision"], gap)

    def _block_in_transaction(self, task_id: str, revision: int, gap: Wire) -> None:
        self.store.db.execute(
            "UPDATE tasks SET state='BLOCKED',gap=? WHERE id=? AND revision=? AND state='ACTIVE'",
            (jcs_bytes(gap), task_id, revision),
        )
        self.store.event(task_id, "dispatch_denied", gap)

    def send(self, row: sqlite3.Row) -> None:
        try:
            if not self._prepare_send(row):
                return
        except Blocked as exc:
            with self.store.transaction():
                self._withdraw_unsent(
                    row, {"status": exc.gap.status, "reason": exc.gap.reason}
                )
            return
        reply = self.client.create(row["invocation"], key=row["key"])
        with self.store.transaction():
            if isinstance(reply, Valid):
                self.crash("before_admission_commit")
                self.store.apply_admission(row["inv"], reply)
            else:
                self.store.db.execute(
                    "UPDATE attempts SET state='UNKNOWN' WHERE inv=?", (row["inv"],)
                )
                self.store.event(
                    row["task"], "uncertain_create", {"invocation_id": row["inv"]}
                )

    def _withdraw_unsent(self, row: sqlite3.Row, gap: Wire) -> None:
        if self.store.db.execute(
            """UPDATE attempts SET state='WITHDRAWN' WHERE inv=?
                      AND state IN ('FROZEN','CREATE_POSSIBLY_SENT')""",
            (row["inv"],),
        ).rowcount:
            self._block_in_transaction(
                row["task"],
                row["rev"],
                gap,
            )
            self.store.event(
                row["task"],
                "withdrawn_unsent",
                {"invocation_id": row["inv"], "reason": gap["reason"]},
            )
            self.store.db.execute(
                "UPDATE cancel_intents SET state='NO_EXECUTION' WHERE inv=? AND state IN ('QUEUED','READ')",
                (row["inv"],),
            )
            self.store.queue_control(row["inv"], "REVOKE")

    def _prepare_send(self, row: sqlite3.Row) -> bool:
        task = self.store.task(row["task"])
        inv = json.loads(row["invocation"])
        if self.store.db.execute(
            "SELECT 1 FROM inbox WHERE task=? AND kind='event' AND processed=0",
            (row["task"],),
        ).fetchone():
            return False
        self.check_fences(inv)
        lease = self.delivery(row)
        if lease is None:
            return False
        self.crash("after_brief")
        with self.store.transaction():
            self.store.event(task["id"], "brief_sent", {"invocation_id": row["inv"]})
        task = self.store.task(row["task"])
        if task["state"] != "ACTIVE" or task["revision"] != row["rev"]:
            raise Blocked("BLOCKED", "send fenced during brief delivery")
        self._validate_send(row, inv, task)
        if not definitely_before(self.clock.now(), stamp(lease), self.clock):
            lease = self.delivery(row)
            if lease is None:
                raise Blocked("BLOCKED", "phase closed during brief delivery")
            self._validate_send(row, inv, task)
        self.check_fences(inv)
        self.crash("before_create_handoff")
        # This commit linearizes create against CoreAPI.cancel_task on any connection.
        # Do not hold SQLite's writer lock while calling the transport.
        with self.store.transaction():
            current = self.store.db.execute(
                """SELECT a.state,t.state AS task_state,t.revision,
                    EXISTS(SELECT 1 FROM client_requests c WHERE c.task=t.id AND c.operation='cancel') AS canceled
                    FROM attempts a JOIN tasks t ON t.id=a.task WHERE a.inv=?""",
                (row["inv"],),
            ).fetchone()
            if current["state"] != "FROZEN":
                return False
            if (
                current["canceled"]
                or current["task_state"] != "ACTIVE"
                or current["revision"] != row["rev"]
            ):
                self._withdraw_unsent(
                    row, {"status": "BLOCKED", "reason": "create fenced before handoff"}
                )
                return False
            if self.store.db.execute(
                """SELECT 1 FROM baseline_holds WHERE body=? UNION ALL
                      SELECT 1 FROM inbox WHERE task=? AND kind='event' AND processed=0""",
                (inv["body_ref"]["body_id"], row["task"]),
            ).fetchone():
                return False
            self.check_fences(inv)
            if not definitely_before(
                self.clock.now(), stamp(inv["start_deadline"]), self.clock
            ):
                raise Blocked("BLOCKED", "start deadline elapsed before handoff")
            if not definitely_before(self.clock.now(), stamp(lease), self.clock):
                raise Blocked("NEED_EVIDENCE", "brief lease elapsed before handoff")
            self.store.db.execute(
                "UPDATE attempts SET state='CREATE_POSSIBLY_SENT' WHERE inv=?",
                (row["inv"],),
            )
            self.store.event(row["task"], "create_send", {"invocation_id": row["inv"]})
        self.crash("after_send_intent")
        # Cancellation after the marker follows this invocation through admission
        # or D8. A local timing failure can still prove that we never used the port.
        if not definitely_before(
            self.clock.now(), stamp(inv["start_deadline"]), self.clock
        ):
            raise Blocked("BLOCKED", "start deadline elapsed during handoff")
        if not definitely_before(self.clock.now(), stamp(lease), self.clock):
            lease = self.delivery(row)
            if lease is None:
                raise Blocked("BLOCKED", "phase closed during lease refresh")
            self._validate_send(row, inv, task)
            self.check_fences(inv)
            if not definitely_before(
                self.clock.now(), stamp(lease), self.clock
            ) or not definitely_before(
                self.clock.now(), stamp(inv["start_deadline"]), self.clock
            ):
                raise Blocked(
                    "BLOCKED", "lease or start deadline elapsed during handoff"
                )
        return True

    def _validate_send(self, row: sqlite3.Row, inv: Wire, task: Wire) -> None:
        graph = PlanGraph.decode(task["graph"])
        node = next(n for n in graph.nodes if n.id == row["node"])
        if self.branch_guard(task, node) != "TRUE":
            raise Blocked("NEED_EVIDENCE", "selected branch condition changed")
        ctx = self.world.snapshot(task)
        refreshed = self.resolver.resolve(task, node, ctx, self.tokens(task))
        refreshed_fields = dict(refreshed.fields)
        for field in ("targets", "forbidden_targets"):
            if any(
                not is_fresh(
                    stamp(e["observed_at"]), self.resolver.max_age_ns, self.clock
                )
                for e in inv[field]
            ):
                raise Blocked("NEED_EVIDENCE", "frozen entity evidence expired")
            old = [
                {k: v for k, v in e.items() if k != "observed_at"} for e in inv[field]
            ]
            new = [
                {k: v for k, v in e.items() if k != "observed_at"}
                for e in refreshed_fields.pop(field)
            ]
            if old != new:
                raise Blocked("NEED_EVIDENCE", "frozen entity binding changed")
        if not definitely_before(
            self.clock.now(), stamp(inv["start_deadline"]), self.clock
        ) or any(inv[k] != v for k, v in refreshed_fields.items()):
            raise Blocked(
                "BLOCKED", "frozen binding, epoch, or deadline no longer current"
            )
        resources = {b["resource_id"]: b["access"] for b in inv["bindings"]}
        concurrent = set(resources.items())
        concurrent_writer = False
        writes = {"TAKEOVER", "DRIVE"}
        for other in self.store.db.execute(
            """SELECT invocation FROM attempts WHERE inv!=? AND state IN
                   ('CREATE_POSSIBLY_SENT','UNKNOWN','PENDING','ADMITTED','VERIFY','RECOVER','CANCEL_SETTLING')""",
            (row["inv"],),
        ):
            previous = json.loads(other[0])
            if previous["body_ref"]["body_id"] != inv["body_ref"]["body_id"]:
                continue
            if any(
                b["resource_id"] in resources
                and (
                    b["access"] in ("DRIVE", "TAKEOVER")
                    or resources[b["resource_id"]] in ("DRIVE", "TAKEOVER")
                )
                for b in previous["bindings"]
            ):
                raise Blocked("NEED_EVIDENCE", "overlapping unresolved attempt")
            bindings = {(b["resource_id"], b["access"]) for b in previous["bindings"]}
            concurrent.update(bindings)
            if writes.intersection(resources.values()) and any(
                access in writes for _, access in bindings
            ):
                if previous["body_ref"] != inv["body_ref"]:
                    raise Blocked(
                        "NEED_EVIDENCE", "concurrent profile revision mismatch"
                    )
                concurrent_writer = True
        if concurrent_writer:
            for combo in ctx.body["compatible_combinations"]:
                approved = {(b["resource_id"], b["access"]) for b in combo["bindings"]}
                if concurrent != approved:
                    continue
                predicates = [
                    sha256_digest(
                        [
                            inv["body_ref"],
                            combo["combination_id"],
                            combo["bindings"],
                            condition,
                        ]
                    )
                    for condition in combo["conditions"]
                ]
                if all(
                    self.verifier.effect_holds(task, key, ctx.qualifications.get(key))
                    == "TRUE"
                    for key in predicates
                ):
                    break
            else:
                raise Blocked(
                    "NEED_EVIDENCE", "no qualified concurrent resource combination"
                )

    def delivery(self, row: sqlite3.Row, operation: str | None = None) -> Wire | None:
        with self.store.transaction():
            state = self.store.db.execute(
                "SELECT closed FROM briefs WHERE inv=?", (row["inv"],)
            ).fetchone()
            if operation:
                self.store.db.execute(
                    "DELETE FROM brief_controls WHERE inv=? AND operation=?",
                    (row["inv"], operation),
                )
            previous_end = None
            if state[0] and operation == "REVOKE":
                previous_end = self.store.db.execute(
                    """SELECT message_id,payload FROM control_outbox
                    WHERE inv=? AND delivered=0 AND operation='END'""",
                    (row["inv"],),
                ).fetchone()
            if state[0] and previous_end is None:
                if operation:
                    self.store.event(
                        row["task"],
                        "control_superseded",
                        {
                            "invocation_id": row["inv"],
                            "operation": operation,
                            "reason": "phase_already_closed",
                        },
                    )
                return None
            brief = json.loads(row["brief"])
            seq = self.store.next_sequence(
                brief["producer"]["id"], brief["producer"]["boot_id"]
            )
            now = timestamp(self.clock)
            brief["producer"]["sequence"] = seq
            if row["execution"]:
                brief["phase"]["execution_id"] = row["execution"]
            if operation is None:
                brief.update(
                    sent_at=now,
                    valid_until={**now, "t": now["t"] + self.briefs.lease_ns},
                )
                self.store.db.execute(
                    "UPDATE briefs SET due=? WHERE inv=?",
                    (now["t"] + self.briefs.period_ns, row["inv"]),
                )
                msg = brief
                schema = "monitoring-brief"
            else:
                msg = {
                    k: brief[k]
                    for k in (
                        "protocol_version",
                        "producer",
                        "brief_id",
                        "phase",
                        "authority_generation",
                        "expected_protection_epoch",
                        "content_digest",
                    )
                }
                msg.update(
                    operation=operation,
                    message_id=self.store.new("control"),
                    issued_at=now,
                    command_seq=(
                        json.loads(previous_end["payload"])["command_seq"]
                        if previous_end
                        else brief["command_seq"]
                    )
                    + 1,
                    reason_code="harness/phase_closed",
                )
                self.store.db.execute(
                    "UPDATE briefs SET closed=1 WHERE inv=?", (row["inv"],)
                )
                schema = "brief-control"
            self.resolver.registry.contracts.validate(
                "./schemas/" + schema + ".schema.json", msg
            )
            self.store.event(
                row["task"],
                "brief_delivery",
                {"invocation_id": row["inv"], "sequence": seq, "operation": operation},
            )
            payload = jcs_bytes(msg)
            if operation:
                if previous_end:
                    self.store.db.execute(
                        """UPDATE control_outbox SET message_id=?,operation='REVOKE',payload=?
                                  WHERE message_id=? AND delivered=0""",
                        (msg["message_id"], payload, previous_end["message_id"]),
                    )
                    self.store.event(
                        row["task"],
                        "control_superseded",
                        {
                            "invocation_id": row["inv"],
                            "operation": "END",
                            "replacement": "REVOKE",
                            "reason": "interrupt_before_delivery",
                            "previous_message_id": previous_end["message_id"],
                            "message_id": msg["message_id"],
                        },
                    )
                else:
                    self.store.db.execute(
                        "INSERT INTO control_outbox(inv,message_id,operation,payload) VALUES(?,?,?,?)",
                        (row["inv"], msg["message_id"], operation, payload),
                    )
                self.store.complete_ready_cancel(row["task"])
        if operation:
            self.crash("control_persisted")
            self.push_control(msg["message_id"], payload)
            return None
        self.briefs.sink.push(payload)
        return dict(msg["valid_until"])

    def push_control(self, identity: str, payload: bytes) -> None:
        if not self.store.db.execute(
            """SELECT 1 FROM control_outbox o WHERE o.message_id=? AND o.delivered=0
                     AND NOT EXISTS(SELECT 1 FROM brief_controls c WHERE c.inv=o.inv AND c.operation='REVOKE' AND o.operation='END')""",
            (identity,),
        ).fetchone():
            return
        self.briefs.sink.push(payload)
        self.crash("control_pushed")
        with self.store.transaction():
            self.store.db.execute(
                "UPDATE control_outbox SET delivered=1 WHERE message_id=?", (identity,)
            )

    def settle_terminal(self, row: sqlite3.Row, reply: Valid[Execution]) -> bool | None:
        task = row["task"]
        inv = json.loads(row["invocation"])
        ready = True
        doc: Wire = dict(reply.value)
        if "result" not in doc or not historical_join(doc, self.world):
            return None
        view = doc["core_evidence"]
        if (
            view.get("availability") != "AVAILABLE"
            or view["boot_fenced"]
            or not is_fresh(stamp(view["captured_at"]), 250_000_000, self.clock)
        ):
            return None
        resources = {r["resource_id"]: r for r in view["resources"]}
        if len(resources) != len(view["resources"]):
            return None
        summary = doc["result"]["evidence"]["controller_summary"]
        fault = summary["record_id"]
        if not summary["stable"] and (doc["state"], doc["cancel"]["state"]) != (
            "FAILED",
            "ACCEPTED",
        ):
            return None
        with self.store.transaction():
            self.store.apply_execution(row["inv"], reply)
            for disp in doc["result"]["resource_dispositions"]:
                rid = disp["resource_id"]
                live = resources.get(rid)
                body = inv["body_ref"]["body_id"]
                measured_clear = bool(
                    live
                    and live["stable"] == "TRUE"
                    and not (
                        live["active_claims"]
                        or live["protection_ids"]
                        or live["dependent_execution_ids"]
                    )
                )
                if disp["disposition"] != "QUARANTINED":
                    if measured_clear:
                        self.store.db.execute(
                            "DELETE FROM resource_fences WHERE body=? AND resource=? AND cause=?",
                            (body, rid, fault),
                        )
                    else:
                        ready = False
                        self.store.db.execute(
                            "INSERT OR IGNORE INTO resource_fences VALUES(?,?,?,?)",
                            (body, rid, fault, row["inv"]),
                        )
                    continue
                cleared = clearance_for(doc, rid, self.authority, self.clock)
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

    def finish_cancel(self, row: sqlite3.Row) -> None:
        inv = json.loads(row["invocation"])
        reply = self.client.execution(
            row["execution"],
            expected=Correlation(invocation_id=row["inv"], **inv["body_ref"]),
        )
        ready = self.settle_terminal(row, reply) if isinstance(reply, Valid) else None
        with self.store.transaction():
            if ready:
                self.store.db.execute(
                    "UPDATE attempts SET state='RECONCILED' WHERE inv=?", (row["inv"],)
                )
                self.store.event(
                    row["task"],
                    "execution_settled",
                    {"invocation_id": row["inv"], "execution_id": row["execution"]},
                )
                self.store.complete_ready_cancel(row["task"])
            else:
                if ready is False:
                    self.store.db.execute(
                        "UPDATE attempts SET state='CANCEL_FENCED' WHERE inv=?",
                        (row["inv"],),
                    )
                self.reconciler.defer(row["inv"], backoff=ready is None)

    def read(self, row: sqlite3.Row) -> None:
        inv = json.loads(row["invocation"])
        reply = self.client.execution(
            row["execution"],
            expected=Correlation(invocation_id=row["inv"], **inv["body_ref"]),
        )
        if not isinstance(reply, Valid):
            with self.store.transaction():
                self.reconciler.defer(row["inv"])
            return
        doc = reply.value
        terminal = "result" in doc
        view = doc["core_evidence"]
        invalid = not terminal and (
            view.get("availability") != "AVAILABLE"
            or view["boot_fenced"]
            or not is_fresh(
                stamp(view["captured_at"]), self.resolver.max_age_ns, self.clock
            )
            or len({r["resource_id"] for r in view["resources"]})
            != len(view["resources"])
            or not {b["resource_id"] for b in inv["bindings"]}.issubset(
                r["resource_id"] for r in view["resources"]
            )
            or view["protection_epoch"] != inv["safety"]["expected_protection_epoch"]
        )
        with self.store.transaction():
            self.store.apply_execution(row["inv"], reply)
            self.store.db.execute(
                "DELETE FROM pending_execution_reads WHERE inv=?", (row["inv"],)
            )
            self.store.event(row["task"], "execution_read", dict(doc))
            if terminal:
                self.store.db.execute(
                    "UPDATE attempts SET state='VERIFY' WHERE inv=?", (row["inv"],)
                )
                self.store.queue_control(row["inv"], "END")
            elif invalid:
                self._block_in_transaction(
                    row["task"],
                    row["rev"],
                    {
                        "status": "NEED_EVIDENCE",
                        "reason": "body epoch or availability changed",
                    },
                )
                self.store.queue_control(row["inv"], "REVOKE")
            else:
                self.reconciler.defer(row["inv"], backoff=False)
        if terminal:
            self.crash("after_terminal_commit")
        elif invalid:
            self.crash("after_invalid_live_commit")

    def record_verification(self, doc: Wire) -> None:
        task_id, revision, subject = (
            doc["task_id"],
            doc["goal_revision"],
            doc["subject_ref"]["id"],
        )
        previous = self.store.db.execute(
            """SELECT id FROM verifications WHERE task=? AND rev=? AND subject=? ORDER BY rowid DESC LIMIT 1""",
            (task_id, revision, subject),
        ).fetchone()
        if previous:
            doc["supersedes"] = previous[0]
        self.resolver.registry.contracts.validate(
            "./schemas/verification.schema.json", doc
        )
        self.store.db.execute(
            "INSERT INTO verifications VALUES(?,?,?,?,?)",
            (
                doc["verification_id"],
                task_id,
                revision,
                subject,
                jcs_bytes(doc),
            ),
        )
        self.store.event(task_id, "verification", doc)

    def verify(self, row: sqlite3.Row) -> None:
        task = self.store.task(row["task"])
        if task["revision"] != row["rev"]:
            with self.store.transaction():
                self.store.event(
                    task["id"],
                    "stale_verification",
                    {"invocation_id": row["inv"], "revision": row["rev"]},
                )
            return
        graph = PlanGraph.decode(task["graph"])
        node = next(n for n in graph.nodes if n.id == row["node"])
        inv, execution = json.loads(row["invocation"]), json.loads(row["latest"])
        card = self.resolver.registry.pinned(inv["capability_ref"]["schema_digest"])
        result = execution["result"]
        self.resolver.registry.contracts.compile(card["result_schema"]).validate(
            result.get("outputs", {})
        )
        joined = historical_join(execution, self.world)
        if not joined or any(
            d["disposition"] == "QUARANTINED" for d in result["resource_dispositions"]
        ):
            raise Blocked("NEED_EVIDENCE", "terminal resources not reconciled")
        subjects = [(node.predicate, {"kind": "EXECUTION", "id": row["execution"]})]
        if node.id == graph.terminal:
            subjects.append(
                (graph.goal_predicate, {"kind": "TASK_REVISION", "id": task["id"]})
            )
        findings = [(p, s, self.world.observe(task, p)) for p, s in subjects]
        with self.store.transaction():
            current = self.store.task(task["id"])
            if current["revision"] != row["rev"]:
                self.store.event(
                    task["id"],
                    "stale_verification",
                    {"invocation_id": row["inv"], "revision": row["rev"]},
                )
                return
            if current["state"] != "ACTIVE":
                return
            for predicate, subject, obs in findings:
                doc = self.verifier.evaluate(
                    task,
                    predicate,
                    obs,
                    execution,
                    joined,
                    subject,
                    self.store.new("verify"),
                )
                self.record_verification(doc)
                if doc["verdict"] != "SUCCESS":
                    self.store.db.execute(
                        "UPDATE tasks SET state=? WHERE id=?",
                        (doc["verdict"], task["id"]),
                    )
                    return
            self.store.db.execute(
                "UPDATE attempts SET state='CLOSED' WHERE inv=?", (row["inv"],)
            )
            self.store.db.execute(
                "UPDATE nodes SET state='DONE' WHERE task=? AND rev=? AND node=?",
                (task["id"], row["rev"], node.id),
            )
            if node.id == graph.terminal:
                self.store.db.execute(
                    "UPDATE tasks SET state='SUCCESS' WHERE id=?", (task["id"],)
                )
