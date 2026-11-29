import json
from copy import deepcopy

import pytest
from policy_harness.inbox import Confirmation

from .scenario.loader import fixed_graph, load_case
from .scenario.projection import project
from .scenario.vectors import assert_vector, vector
from .test_ph_crash_matrix import SimulatedCrash, restart
from .test_ph_reconcile import frozen


@pytest.fixture
def a02_factory(scenarios_dir, rig_factory, attach_inbox):
    case = load_case(scenarios_dir, "A02")

    def make(excluded=()):
        r = rig_factory(
            lambda cards: {
                "primary": fixed_graph(case, cards, "cup.red", 1),
                "corrected": fixed_graph(case, cards, "cup.blue", 2),
            },
            excluded=excluded,
        )
        attach_inbox(r)
        r.case = case
        r.monitor.start_stream(sequence=15)
        r.inbox.subscribe(r.monitor.producer, r.monitor.boot, 15)
        return r

    return make


def corrected(r):
    return Confirmation(
        "user",
        r.task,
        1,
        "obs.asr.01",
        {"plan": "corrected", "target": "cup.blue", "forbidden": ["cup.red"]},
    )


def interrupt(r, example):
    a = frozen(r)
    r.driver.step()
    eid = r.store.db.execute(
        "SELECT execution FROM attempts WHERE inv=?", (a["inv"],)
    ).fetchone()[0]
    event = example("event.user-correction-interrupt")
    event["scope"].update(task_id=r.task, execution_ids=[eid])
    ctx = event["detection"]["phase_contexts"][0]
    ctx.update(
        task_id=r.task,
        plan_node_id="red",
        invocation_id=a["inv"],
        execution_id=eid,
        brief_id=json.loads(a["brief"])["brief_id"],
    )
    event["interrupt"]["affected_execution_ids"] = [eid]
    obs = example("observation.utterance-new-request")
    obs.update(observation_id="obs.asr.01")
    obs["utterance"]["transcript"] = event["payload"]["utterance"]
    obs, event = r.monitor.publish(obs), r.monitor.publish(event)
    r.inputs.confirmations[r.task] = corrected(r)
    r.inbox.ingest(r.task, "monitor.local", event)
    assert r.store.task(r.task)["state"] == "ACTIVE"
    assert not r.inbox.complete_resync(r.task)
    r.inbox.ingest(r.task, "monitor.local", obs)
    r.inbox.ingest(r.task, "monitor.local", event)
    return eid


def drain_cancel(r):
    r.driver.run_until_idle()
    r.clock.advance(10_000_000)
    r.driver.run_until_idle()


def test_a02_retreat(a02_factory, example):
    r = a02_factory()
    interrupt(r, example)
    drain_cancel(r)
    assert r.inbox.complete_resync(r.task)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "SUCCESS"
    nodes = [
        (v["goal_revision"], v["plan_node_id"]) for v in r.provider.payloads.values()
    ]
    assert nodes == [
        (1, "red"),
        (2, "retreat"),
        (2, "new"),
        (2, "blue_carry"),
        (2, "blue_stage"),
        (2, "blue_release"),
    ]
    assert r.world.placed == "cup.blue" and r.world.held is None
    assert all(
        inv["params"]["target_id"] == "cup.blue"
        and inv["forbidden_targets"][0]["entity_id"] == "cup.red"
        for inv in r.provider.payloads.values()
        if inv["goal_revision"] == 2
    )
    assert (
        r.store.db.execute("SELECT COUNT(*) FROM verifications WHERE rev=1").fetchone()[
            0
        ]
        == 0
    )


@pytest.mark.parametrize(
    ("excluded", "reason"),
    [
        ((), "UNAUTHORIZED"),
        (("sim.safe_putback_unknown_payload",), "CAPABILITY_UNAVAILABLE"),
    ],
)
def test_a02_restore_blocked(a02_factory, example, excluded, reason):
    r = a02_factory(excluded)
    interrupt(r, example)
    r.world.held = "unknown.load"
    drain_cancel(r)
    assert r.inbox.complete_resync(r.task)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["gap"]["status"] == reason
    assert r.provider.activations == 1
    assert not any(m["phase"]["goal_revision"] == 2 for m in r.monitor.messages)


@pytest.mark.parametrize("cut", ["before_checkpoint_commit", "after_checkpoint_commit"])
def test_f02a_checkpoint(a02_factory, example, attach_inbox, cut):
    r = a02_factory()
    a = frozen(r)
    r.monitor.retention = 1
    r.monitor.publish(example("observation.utterance-new-request"))
    last = r.monitor.publish(example("observation.utterance-new-request"))
    r.inbox.open_gap(r.task, r.monitor.producer, r.monitor.boot, 17, 17)
    assert (
        r.store.db.execute(
            "SELECT state FROM attempts WHERE inv=?", (a["inv"],)
        ).fetchone()[0]
        == "WITHDRAWN"
    )
    assert not r.inbox.complete_resync(r.task)
    inputs = r.inputs
    restart(r)
    attach_inbox(r, inputs)
    for doc in r.monitor.replay(15):
        r.inbox.ingest(r.task, "monitor.local", doc)
    assert not r.inbox.complete_resync(r.task)
    inputs.confirmations[r.task] = corrected(r)

    def crash(point):
        if point == cut:
            raise SimulatedCrash

    r.executor.crash = crash
    with pytest.raises(SimulatedCrash):
        r.inbox.complete_resync(r.task)
    restart(r)
    attach_inbox(r, inputs)
    assert r.inbox.complete_resync(r.task) == (cut == "before_checkpoint_commit")
    cp = r.store.db.execute("SELECT * FROM resync_checkpoints").fetchone()
    assert (cp["old_cursor"], cp["baseline"], cp["processed"], cp["active"]) == (
        15,
        16,
        last["producer"]["sequence"],
        1,
    )
    assert r.store.db.execute("SELECT cursor FROM producer_cursors").fetchone()[0] == 15
    logs = r.api.stream_task_events("user", r.task)
    confirm = next(e for e in logs if e["kind"] == "intent_confirmed")
    resume = next(e for e in logs if e["kind"] == "resync_resumed")
    assert (
        r.store.task(r.task)["revision"] == 2
        and confirm["data"]["ref"] == corrected(r).ref
    )
    assert_vector(
        vector(r.case, "F02a"),
        {
            "confirmed": project(confirm),
            "resume": project(resume),
        },
    )
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "SUCCESS"
    assert all(v["goal_revision"] == 2 for v in r.provider.payloads.values())


def test_f02b_partial_clearance_before_reuse(a02_factory, example):
    r = a02_factory()
    eid = interrupt(r, example)
    r.provider.stop_fault = True
    drain_cancel(r)
    assert not r.inbox.complete_resync(r.task)
    assert {
        row[0] for row in r.store.db.execute("SELECT resource FROM resource_fences")
    } == {"RA", "RH"}
    clear = r.s0.clear(eid, ["RA"])
    bad = deepcopy(clear)
    bad["cleared_resource_ids"] = ["RH"]
    r.s0.clearances.append(bad)
    assert not r.inbox.complete_resync(r.task)
    assert {
        row[0] for row in r.store.db.execute("SELECT resource FROM resource_fences")
    } == {"RH"}
    assert r.provider.activations == 1
    r.s0.clear(eid, ["RH"])
    assert r.inbox.complete_resync(r.task)
    r.driver.run_until_idle()
    logs = r.api.stream_task_events("user", r.task)
    pending = next(
        e
        for e in logs
        if e["kind"] == "cancel_read" and e["data"]["state"] == "STOPPING"
    )
    fault = next(
        e for e in logs if e["kind"] == "cancel_read" and e["data"]["state"] == "FAILED"
    )
    fence = next(
        e
        for e in logs
        if e["kind"] == "resource_quarantined" and e["data"]["resource_id"] == "RH"
    )
    cleared = next(
        e
        for e in logs
        if e["kind"] == "resource_cleared" and e["data"]["resource_id"] == "RH"
    )
    reuse = next(
        e
        for e in logs
        if e["kind"] == "execution_read"
        and e["cursor"] > cleared["cursor"]
        and any(
            d["resource_id"] == "RH"
            for d in e["data"]["result"]["resource_dispositions"]
        )
    )
    assert_vector(
        vector(r.case, "F02b"),
        {
            "pending": (pending["cursor"], pending["data"]),
            "fault": (fault["cursor"], fault["data"]),
            "fence": project(fence),
            "cleared": project(cleared),
            "reuse": (
                reuse["cursor"],
                {
                    "资源": next(
                        r["resource_id"]
                        for r in reuse["data"]["result"]["resource_dispositions"]
                        if r["resource_id"] == cleared["data"]["resource_id"]
                    )
                },
            ),
        },
        external={"authoritative"},
    )
    assert r.store.task(r.task)["state"] == "SUCCESS"


def test_a02_stale_terminal_cannot_commit(a02_factory, example):
    r = a02_factory()
    interrupt(r, example)
    drain_cancel(r)
    old = r.store.db.execute("SELECT * FROM attempts WHERE rev=1").fetchone()
    assert r.inbox.complete_resync(r.task)
    r.executor.verify(old)
    assert r.store.db.execute("SELECT COUNT(*) FROM verifications").fetchone()[0] == 0
    assert (
        r.store.task(r.task)["revision"] == 2
        and r.store.task(r.task)["state"] == "PLANNING"
    )


def test_f02c_live_blue_refresh(a02_factory, example):
    from policy_harness.canonical import brief_content_digest

    r = a02_factory()
    red = interrupt(r, example)
    old = r.monitor.messages[0]
    drain_cancel(r)
    assert r.inbox.complete_resync(r.task)
    while not r.store.db.execute(
        "SELECT 1 FROM attempts WHERE node='new' AND state='ADMITTED'"
    ).fetchone():
        assert r.driver.step()
    r.provider.auto_finish = False
    r.driver.step()
    initial = r.monitor.messages[-1]
    r.monitor.reboot(r.clock)
    r.monitor.receive(old)
    before = len(r.monitor.messages)
    r.clock.advance(r.executor.briefs.period_ns)
    assert r.driver.step() and r.driver.step()
    refresh = r.monitor.messages[-1]
    r.registry.contracts.validate("./schemas/monitoring-brief.schema.json", refresh)
    for k in ("issued_at", "command_seq", "brief_id", "content_digest"):
        assert refresh[k] == initial[k]
    assert refresh["content_digest"] == brief_content_digest(refresh)
    assert refresh["phase"]["execution_id"] and refresh["phase"]["goal_revision"] == 2
    assert refresh["producer"]["sequence"] > initial["producer"]["sequence"]
    assert (
        refresh["sent_at"]["t"] > initial["sent_at"]["t"]
        and refresh["valid_until"]["t"] > initial["valid_until"]["t"]
    )
    assert (
        sum(
            m.get("operation") == "REVOKE"
            and m["phase"]["invocation_id"] == old["phase"]["invocation_id"]
            for m in r.monitor.messages
        )
        == 1
    )
    assert all(
        m["phase"].get("execution_id") != red for m in r.monitor.messages[before:]
    )
    r.provider.auto_finish = True
    r.clock.advance(10_000_000)
    r.driver.run_until_idle()
    assert r.store.task(r.task)["state"] == "SUCCESS"


def test_revision_two_cancel_excludes_revision_one_outcome(a02_factory, example):
    r = a02_factory()
    old = interrupt(r, example)
    drain_cancel(r)
    assert r.inbox.complete_resync(r.task)
    while not r.store.db.execute(
        "SELECT 1 FROM attempts WHERE rev=2 AND state='ADMITTED'"
    ).fetchone():
        assert r.driver.step()
    r.api.cancel_task("user", r.task, "new-revision-stop")
    r.provider.inject("cancelExecution", "before", 503)
    drain_cancel(r)
    assert r.provider.executions[old]["cancel"]["state"] == "COMPLETED"
    assert r.api.query_task("user", r.task)["state"] == "CANCEL_NOT_APPLIED"
    events = r.api.stream_task_events("user", r.task)
    last = next(e["data"] for e in reversed(events) if e["kind"] == "cancel_finalized")
    assert last == {
        "revision": 2,
        "state": "CANCEL_NOT_APPLIED",
        "outcomes": ["NOT_APPLIED"],
    }
    assert any(
        e["kind"] == "cancel_read" and e["data"]["execution_id"] == old for e in events
    )
    # Earlier implementations persisted the mixed-revision projection. Restore it
    # from the original per-attempt outcomes, without changing revision-one history.
    with r.store.transaction():
        r.store.db.execute(
            "UPDATE tasks SET state='CANCEL_PARTIALLY_APPLIED' WHERE id=?", (r.task,)
        )
    restart(r)
    assert r.api.query_task("user", r.task)["state"] == "CANCEL_NOT_APPLIED"
    assert r.api.stream_task_events("user", r.task)[-1]["data"] == last
