import json
import sqlite3
from collections.abc import Callable

from ...evidence import historical_join
from ...kernel import HistoryMatches, Services
from ...model import Document
from ...ports import (
    PhaseClosed,
    Query,
    TerminalLedgerObserved,
)
from ...s1.port import TransportIOError
from ...store.sqlite import ConnectionView, Tx

ExecutionFenced = Query[str, bool](
    "execution_fenced",
    lambda db, eid: (
        db.one(
            "SELECT 1 FROM resource_fences WHERE cause_type='EXECUTION' AND cause=?",
            (eid,),
        )
        is not None
    ),
)


def cancel_evidence(
    db: ConnectionView, task: str, rev: int
) -> tuple[bytes, ...] | None:
    records = []
    for a in db.rows(
        "SELECT a.inv,a.state,a.admission,a.eid,a.view,e.payload FROM attempts a "
        "LEFT JOIN body_snapshots s USING(inv) "
        "LEFT JOIN execution_revisions e ON (e.eid,e.revision)=(a.eid,a.latest) AND s.inv IS NOT NULL "
        "AND json_type(CAST(e.payload AS TEXT),'$.result')='object' "
        "WHERE a.task=? AND a.rev<=? ORDER BY a.inv",
        (task, rev),
    ):
        if (
            not db.ask(PhaseClosed, a["inv"])
            or db.ask(ExecutionFenced, a["eid"])
            or a["view"] == "QUARANTINED"
        ):
            return None
        if a["eid"] is None and (
            a["state"] in ("BLOCKED", "ABSENT", "REJECTED")
            or a["admission"] == "REJECTED"
        ):
            continue
        if a["state"] != "CLOSED" or a["view"] != "CURRENT" or a["payload"] is None:
            return None
        records.append(bytes(a["payload"]))
    return tuple(records)


def record_terminal_cancel(
    tx: Tx, a: sqlite3.Row, execution_state: str, cancel: str
) -> None:
    if cancel in ("ACCEPTED", "COMPLETED"):
        tx.db.execute(
            "UPDATE cancel_intents SET state='REGISTERED' WHERE inv=? AND state IN ('READY','READ')",
            (a["inv"],),
        )
        return
    if cancel not in ("NONE", "TOO_LATE"):
        return
    changed = tx.db.execute(
        "UPDATE cancel_intents SET state='NOT_APPLIED' WHERE inv=? AND state!='NOT_APPLIED'",
        (a["inv"],),
    )
    if changed.rowcount:
        tx.event(
            a["task"],
            "cancel_not_applied",
            {
                "invocation_id": a["inv"],
                "execution_id": a["eid"],
                "execution_state": execution_state,
                "revision": a["rev"],
            },
        )


def project_cancel(
    tx: Tx, task: str, rev: int, checked: tuple[bytes, ...] | None = None
) -> bool:
    local = cancel_evidence(tx, task, rev)
    if local is None:
        if checked is None:
            # Older versions could publish a terminal task while settlement was in flight.
            changed = tx.db.execute(
                "UPDATE tasks SET state='CANCEL_REQUESTED' WHERE task=? AND rev=? AND state IN "
                "('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')",
                (task, rev),
            )
            if changed.rowcount:
                tx.event(task, "cancel_settlement_pending", {"revision": rev})
        return False
    if checked is not None and local != checked:
        return False
    outcomes = [
        r[0]
        for r in tx.db.execute(
            "SELECT DISTINCT CASE c.state WHEN 'REGISTERED' THEN 'APPLIED' ELSE c.state END AS outcome "
            "FROM cancel_intents c JOIN attempts a USING(inv) WHERE a.task=? AND a.rev=? ORDER BY outcome",
            (task, rev),
        )
    ]
    if any(value not in ("APPLIED", "NOT_APPLIED") for value in outcomes):
        return False
    state = "CANCEL_SETTLED"
    if "NOT_APPLIED" in outcomes:
        state = (
            "CANCEL_PARTIALLY_APPLIED"
            if "APPLIED" in outcomes
            else "CANCEL_NOT_APPLIED"
        )
    changed = tx.db.execute(
        "UPDATE tasks SET state=? WHERE task=? AND rev=? AND state!=? "
        "AND (state IN ('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED') "
        "OR (state='CANCEL_REQUESTED' AND ?))",
        (state, task, rev, state, checked is not None),
    )
    if changed.rowcount:
        tx.event(
            task,
            "cancel_finalized",
            {"revision": rev, "state": state, "outcomes": outcomes},
        )
    return bool(changed.rowcount)


def on_terminal(tx: Tx, e: TerminalLedgerObserved) -> None:
    record_terminal_cancel(tx, e.attempt, e.state, e.cancel)


def repair_withdraw(tx: Tx) -> None:
    for (task,) in tx.db.execute(
        "SELECT DISTINCT task FROM attempts JOIN tasks USING(task) JOIN outbox USING(inv) "
        "WHERE tasks.state='CANCEL_REQUESTED' AND attempts.state='FROZEN' AND outbox.frozen=1"
    ).fetchall():
        tx.withdraw_frozen(task)


def repair_cancel(tx: Tx) -> None:
    for a in tx.db.execute(
        "SELECT a.*,e.payload FROM attempts a JOIN execution_revisions e ON (e.eid,e.revision)=(a.eid,a.latest) "
        "JOIN cancel_intents c USING(inv) WHERE a.view IN ('CURRENT','UNKNOWN') "
        "AND json_type(CAST(e.payload AS TEXT),'$.result')='object' "
        "AND (c.state IN ('READY','READ') OR (c.state='REGISTERED' AND "
        "json_extract(CAST(e.payload AS TEXT),'$.cancel.state') IN ('NONE','TOO_LATE')))"
    ).fetchall():
        record = json.loads(a["payload"])
        record_terminal_cancel(tx, a, record["state"], record["cancel"]["state"])
    for task, rev in tx.db.execute(
        "SELECT task,rev FROM tasks WHERE state IN ('CANCEL_SETTLED','CANCEL_NOT_APPLIED','CANCEL_PARTIALLY_APPLIED')"
    ).fetchall():
        project_cancel(tx, task, rev)


class CancelProjection:
    def __init__(self, services: Services) -> None:
        self.services = services
        self.store, self.clock, self.delay = (
            services.store,
            services.clock,
            services.config.poll_ns,
        )
        self._history_retry_at: dict[tuple[str, int], int] = {}
        self.history_matches: Callable[[Document], bool] = services.bindings.get(
            HistoryMatches,
            lambda record: historical_join(record, services.ports.authority),
        )

    def finalize_cancel(self) -> bool:
        for task, rev in self.store.rows(
            "SELECT task,rev FROM tasks WHERE state='CANCEL_REQUESTED' ORDER BY rowid"
        ):
            key = (task, rev)
            if self.clock.now().t < self._history_retry_at.get(key, 0):
                continue
            self._history_retry_at.pop(key, None)
            with self.store.snapshot() as view:
                evidence = cancel_evidence(view, task, rev)
            if evidence is None:
                continue
            records = (json.loads(raw) for raw in evidence)
            try:
                joined = all(self.history_matches(r) for r in records)
            except TransportIOError:
                self._history_retry_at[key] = self.clock.now().t + self.delay
                continue
            if joined:
                with self.store.transaction() as tx:
                    if project_cancel(tx, task, rev, evidence):
                        return True
        return False
