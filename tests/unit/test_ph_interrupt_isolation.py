import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from policy_harness.plan import ThreadPlanner

from .test_ph_reconcile import frozen


def test_interrupt_isolation_stalled_planner(rig, attach_inbox, example):
    r = rig
    row = frozen(r)
    r.provider.auto_finish = False
    r.driver.step()
    r.driver.step()
    entered, release = Event(), Event()
    graph = r.planner.plans["primary"]

    def stalled(snapshot):
        entered.set()
        if not release.wait(10):
            raise TimeoutError
        return graph

    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            r.driver.planner = ThreadPlanner(pool, stalled)
            second = r.api.submit_task("user", "second", r.intent).task_id
            assert r.driver.step() and entered.wait(2)
            inbox = attach_inbox(r)
            inbox.subscribe("monitor.local", "monitor.01", 16)
            msg = example("event.user-correction-interrupt")
            msg["scope"]["task_id"] = r.task
            msg["detection"]["phase_contexts"][0].update(
                task_id=r.task,
                brief_id=json.loads(row["brief"])["brief_id"],
                plan_node_id="find",
                invocation_id=row["inv"],
                execution_id="exec." + row["inv"],
            )
            inbox.ingest(r.task, "monitor.local", msg)
            assert r.store.task(r.task)["state"] == "FENCED"
            assert (
                r.store.db.execute("SELECT inv FROM cancel_intents").fetchone()[0]
                == row["inv"]
            )
            r.api.cancel_task("user", second, "stop-planning")
            assert r.driver.step() and r.driver.step()
            assert (
                r.provider.executions["exec." + row["inv"]]["cancel"]["state"]
                == "ACCEPTED"
            )
            assert not release.is_set()
        finally:
            release.set()
    r.driver.run_until_idle()
    assert r.store.task(second)["graph"] is None


def test_driver_lane_order(rig, attach_inbox, example, monkeypatch):
    """Compete one item from each lane, including older graph work and a newer planner ticket."""
    from policy_harness.canonical import jcs_bytes

    r = rig
    graph = r.planner.plans["primary"]
    db = r.store.db
    first = frozen(r)

    def planned(request):
        ident = r.api.submit_task("user", request, r.intent).task_id
        with r.store.transaction():
            db.execute(
                "UPDATE tasks SET graph=?,state='ACTIVE' WHERE id=?",
                (jcs_bytes(graph.encode()), ident),
            )
            db.execute("INSERT INTO nodes VALUES(?,1,'find','READY')", (ident,))
        return r.store.task(ident)

    older = planned("older-ready")
    sender = planned("pending-send")
    r.executor.prepare(sender, graph.nodes[0])
    verifier = planned("pending-verify")
    r.executor.prepare(verifier, graph.nodes[0])
    with r.store.transaction():
        db.execute("UPDATE attempts SET state='VERIFY' WHERE task=?", (verifier["id"],))
    planned_id = r.api.submit_task("user", "planner", r.intent).task_id
    r.driver.pending[(planned_id, 1)] = r.planner.request(r.store.task(planned_id))
    r.provider.auto_finish = False
    r.executor.send(first)
    r.clock.advance(r.executor.briefs.period_ns)
    gap = r.api.submit_task("user", "gap", r.intent).task_id
    inbox = attach_inbox(r)
    r.monitor.start_stream(sequence=1)
    inbox.subscribe("monitor.local", r.monitor.boot, 0)
    inbox.ingest(
        gap,
        "monitor.local",
        r.monitor.publish(example("observation.utterance-new-request")),
    )
    inbox.open_gap(gap, "monitor.local", r.monitor.boot, 2, 2)

    def step():
        assert r.driver.step()

    reads = len(r.provider.calls)
    step()  # replay became contiguous at the new baseline without another arrival
    assert (
        db.execute("SELECT processed FROM inbox").fetchone()[0] == 1
        and len(r.provider.calls) == reads
    )
    step()
    assert r.provider.calls[reads:] == ["getExecution"]
    before = len(r.monitor.messages)
    step()
    assert (
        len(r.monitor.messages) == before + 1
        and r.monitor.messages[-1]["phase"]["execution_id"]
    )
    # Probe order here; independent behavioral tests exercise the actions themselves.
    performed = []

    def consume(name, row):
        performed.append(name)
        with r.store.transaction():
            db.execute(
                "UPDATE attempts SET state='WITHDRAWN' WHERE inv=?", (row["inv"],)
            )

    monkeypatch.setattr(r.executor, "send", lambda row: consume("send", row))
    monkeypatch.setattr(r.executor, "verify", lambda row: consume("verify", row))
    step()
    assert performed == ["send"] and r.store.task(planned_id)["graph"] is None
    step()
    assert r.store.task(planned_id)["graph"] and performed == ["send"]
    assert not db.execute(
        "SELECT 1 FROM attempts WHERE task=?", (older["id"],)
    ).fetchone()
    step()
    assert performed == ["send", "verify"]


@pytest.mark.parametrize("change", ["cancel", "fence", "revision"])
def test_driver_discards_stale_ticket(rig, change):
    r = rig
    assert r.driver.step()
    key = (r.task, 1)
    assert key in r.driver.pending
    if change == "cancel":
        r.api.cancel_task("user", r.task, "cancel")
    else:
        with r.store.transaction():
            if change == "revision":
                r.store.db.execute("UPDATE tasks SET revision=2 WHERE id=?", (r.task,))
            else:
                r.store.db.execute(
                    "UPDATE tasks SET state='FENCED' WHERE id=?", (r.task,)
                )
    assert r.driver.step()
    assert key not in r.driver.pending and r.store.task(r.task)["graph"] is None
    assert (
        r.api.stream_task_events("user", r.task)[-1]["kind"] == "stale_plan_discarded"
    )


def test_controls_and_cancel_progress_during_slow_lookup_retries(rig, monkeypatch):
    from policy_harness.s1.port import TransportIOError

    r = rig
    r.provider.auto_finish = False
    for key in ("first", "second"):
        if key == "second":
            r.api.submit_task("user", key, r.intent)
        r.provider.inject("createExecution", "before", 503)
        r.driver.run_until_idle()
    assert (
        r.store.db.execute(
            "SELECT COUNT(*) FROM attempts WHERE state='UNKNOWN'"
        ).fetchone()[0]
        == 2
    )
    task = r.api.submit_task("user", "third", r.intent).task_id
    r.driver.run_until_idle()
    a = r.store.db.execute("SELECT * FROM attempts WHERE task=?", (task,)).fetchone()
    r.api.cancel_task("user", task, "stop")
    r.store.queue_control(a["inv"], "REVOKE")
    exchange = r.provider.exchange
    failures = []

    def slow(request):
        if request.op == "lookupInvocation":
            failures.append(request)
            r.clock.advance(11_000_000)
            raise TransportIOError("ledger unavailable")
        return exchange(request)

    monkeypatch.setattr(r.provider, "exchange", slow)
    r.clock.advance(11_000_000)
    for step in range(1, 5):
        assert r.driver.step()
        if step == 1:
            assert r.monitor.messages[-1].get("operation") == "REVOKE"
        if r.provider.executions[a["execution"]]["cancel"]["state"] == "ACCEPTED":
            break
    assert step <= 4 and failures
    assert r.provider.executions[a["execution"]]["cancel"]["state"] == "ACCEPTED"


@pytest.mark.parametrize("previous", ["refresh", "ordinary_poll", "failed_retry"])
def test_fresh_refresh_precedes_ready_planner(rig, previous):
    r = rig
    frozen(r)
    r.provider.auto_finish = False
    assert r.driver.step() and r.driver.step()
    if previous == "refresh":
        r.clock.advance(r.executor.briefs.period_ns)
        assert r.driver.step()
    else:
        for _ in range(2 if previous == "failed_retry" else 1):
            r.clock.advance(11_000_000)
            if previous == "failed_retry":
                r.provider.inject("getExecution", "before", 503)
            assert r.driver.step()
    other = r.api.submit_task("user", "planner", r.intent).task_id
    r.driver.pending[(other, 1)] = r.planner.request(r.store.task(other))
    r.clock.advance(r.executor.briefs.period_ns)
    count = len(r.monitor.messages)
    assert r.driver.step()
    assert (
        len(r.monitor.messages) == count + 1
        and r.monitor.messages[-1]["sent_at"]["t"] == r.clock.now().t
    )
    assert r.store.task(other)["graph"] is None


@pytest.mark.parametrize("persisted", [False, True], ids=["queued", "outbox"])
def test_contiguous_interrupt_supersedes_undelivered_end(
    rig, attach_inbox, example, monkeypatch, persisted
):
    from .test_ph_crash_matrix import SimulatedCrash

    r = rig
    a = frozen(r)
    r.driver.step()
    inbox = attach_inbox(r)
    msg = example("event.user-correction-interrupt")
    msg["scope"]["task_id"] = r.task
    msg["detection"]["phase_contexts"][0].update(
        task_id=r.task, invocation_id=a["inv"], execution_id="exec." + a["inv"]
    )
    inbox.subscribe(
        msg["producer"]["id"],
        msg["producer"]["boot_id"],
        msg["producer"]["sequence"] - 1,
    )
    r.store.queue_control(a["inv"], "END")
    if persisted:

        def cut(point):
            if point == "control_persisted":
                raise SimulatedCrash

        r.executor.crash = cut
        with pytest.raises(SimulatedCrash):
            r.driver.step()
        r.executor.crash = lambda _: None
        import json

        old = json.loads(
            r.store.db.execute(
                "SELECT payload FROM control_outbox WHERE inv=?", (a["inv"],)
            ).fetchone()[0]
        )
    with monkeypatch.context() as delayed:
        delayed.setattr(inbox, "_drain", lambda *_: None)
        inbox.ingest(r.task, msg["producer"]["id"], msg)
    assert r.driver.step() and r.driver.step()
    controls = [m["operation"] for m in r.monitor.messages if "operation" in m]
    assert controls == ["REVOKE"]
    assert r.store.task(r.task)["state"] == "FENCED"
    assert any(
        e["kind"] == "control_superseded"
        and e["data"].get("operation") == "END"
        and e["data"].get("replacement") == "REVOKE"
        for e in r.api.stream_task_events("user", r.task)
    )
    if persisted:
        sent = r.monitor.messages[-1]
        assert (
            sent["message_id"] != old["message_id"]
            and sent["command_seq"] > old["command_seq"]
        )
        out = r.store.db.execute(
            "SELECT payload,delivered FROM control_outbox WHERE inv=?", (a["inv"],)
        ).fetchone()
        assert json.loads(out["payload"]) == sent and out["delivered"] == 1
