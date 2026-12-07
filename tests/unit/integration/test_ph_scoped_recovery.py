import json

from policy_harness.model import stamp

from .test_ph_dispatch_qualification import start_pair
from .test_ph_retry_budget import changed_observation, fail_phase, release
from .test_ph_stream_interleavings import review_event


def test_multi_brief_slot_denials_cannot_be_lost(rig, example, monkeypatch):
    start_pair(rig, monkeypatch, ["TRUE"])
    rig.planner.graphs[2] = rig.planner.graphs[1]
    rig.until(lambda: len(rig.s0.activations) == 2)
    briefs = [
        json.loads(r[0])
        for r in rig.store.rows("SELECT payload FROM briefs ORDER BY rowid")
    ]
    event = example("event.required-clause-unarmed-grace-expired")
    event["observed_at"] = stamp(rig.clock.now())
    event["scope"].update(task_id=rig.task, resource_ids=["RA", "RH", "LA", "LH"])
    template = event["detection"]["phase_contexts"][0]
    contexts, failures = [], []
    for index, brief in enumerate(briefs):
        slots = ["motion_envelope"]
        if index == 1:
            slots.append("contact_force_envelope")
        phase = brief["phase"]
        contexts.append(
            {
                **template,
                **{
                    k: phase[k]
                    for k in (
                        "task_id",
                        "goal_revision",
                        "plan_node_id",
                        "attempt",
                        "invocation_id",
                    )
                },
                "brief_id": brief["brief_id"],
                "clause_ids": slots,
                "evaluated_protection_epoch": brief["expected_protection_epoch"],
            }
        )
        failures.extend(
            {
                "brief_id": brief["brief_id"],
                "clause_id": slot,
                "missing_stream_refs": ["sim.stream"],
                "failure": "UNSUPPORTED"
                if slot == "motion_envelope"
                else "GRACE_EXPIRED",
            }
            for slot in slots
        )
    event["detection"].update(phase_contexts=contexts, clause_failures=failures)
    rig.monitor.interrupt(rig.task, event, rig.s0, receipt_first=False)
    rig.driver.run_until_idle()
    release(rig, event)
    for _ in range(5):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.run_until_idle()
    assert len(rig.s0.activations) == 2 and not rig.store.one(
        "SELECT 1 FROM retry_budgets"
    )
    denials = rig.store.rows(
        "SELECT inv,state FROM rearm_failures WHERE event=? AND slot='motion_envelope'",
        (event["event_id"],),
    )
    assert {(r["inv"], r["state"]) for r in denials} == {
        (i, "DENIED") for i in rig.s0.activations
    }

    left = rig.store.one(
        "SELECT * FROM rearm_failures WHERE brief=? AND slot='motion_envelope'",
        (briefs[1]["brief_id"],),
    )
    obs = changed_observation(rig, left)
    assert not rig.budgets.offer_change(
        left["event"], left["slot"], obs["observation_id"]
    )
    rig.world.changes[obs["payload_ref"]]["brief_id"] = left["brief"]
    assert rig.budgets.offer_change(
        left["event"], left["slot"], obs["observation_id"], brief_id=left["brief"]
    )
    assert (
        rig.store.one(
            "SELECT state FROM rearm_failures WHERE brief=? AND slot='motion_envelope'",
            (briefs[0]["brief_id"],),
        )[0]
        == "DENIED"
    )


def test_opaque_id_cannot_release_another_baseline_event(rig, example):
    task = rig.start()
    first = example("event.baseline-fall-unknown-intent")
    first["scope"]["task_id"] = task
    receipt1 = rig.s0.protect(first)
    del first["protection_ref"], first["payload"]["requested_level"]
    second = example("event.baseline-fall-idle")
    second["scope"]["task_id"] = task
    second["protection_ref"] = "baseline-event/" + first["event_id"]
    receipt2 = rig.s0.protect(second)
    for m in (first, second):
        rig.inbox.ingest(
            "monitor.local", task, rig.monitor.publish(task, m, deliver=False)
        )
    rig.inbox.ingest("s0.local", task, receipt2)
    rig.driver.run_until_idle()
    assert not rig.s0.activations
    assert rig.store.one("SELECT COUNT(*) FROM resource_fences WHERE rid='*'")[0] == 1
    rig.inbox.ingest("s0.local", task, receipt1)
    rig.until(lambda: rig.s0.activations)
    assert not rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")


def test_idle_protection_needs_cause_specific_s0_evidence_after_restart(
    rig, example, monkeypatch
):
    task = rig.start()
    for cause in ("p1", "p2"):
        event = example("event.baseline-fall-idle")
        event.update(event_id="event." + cause, protection_ref=cause)
        event["scope"].update(task_id=task, resource_ids=["RH"])
        rig.inbox.ingest("s0.local", task, rig.s0.protect(event))
    rig.s0.protected["RH"] = ["p1", "p2"]
    rig.api.cancel_task("operator", task, "stop")
    rig.driver.run_until_idle()
    rig.restart()

    def causes():
        return {
            r[0]
            for r in rig.store.rows("SELECT cause FROM resource_fences WHERE rid='RH'")
        }

    assert causes() == {"p1", "p2"}
    snapshot = rig.s0.snapshot

    def tick():
        rig.clock.advance(300_000_000)
        rig.driver.run_until_idle()

    # Absence alone, even measured, cannot clear a receipt at the same epoch.
    rig.s0.protected["RH"] = ["p1"]
    tick()
    assert "p2" in causes()
    rig.s0.protection_epoch += 1

    def unreliable():
        value = snapshot()
        resource = next(r for r in value["resources"] if r["resource_id"] == "RH")
        resource["stable"] = "UNKNOWN"
        return value

    with monkeypatch.context() as local:
        local.setattr(rig.s0, "snapshot", unreliable)
        tick()
        assert causes() == {"p1", "p2"}

    def wrong_issuer(body):
        view = snapshot()
        view["source"] = {"id": "another.arbiter", "boot_id": "ctrl.1"}
        return view

    with monkeypatch.context() as local:
        local.setattr(rig.s0, "body_evidence", wrong_issuer)
        tick()
        assert causes() == {"p1", "p2"}
    tick()
    assert causes() == {"p1"}
    rig.s0.protected["RH"] = []
    rig.s0.protection_epoch += 1
    tick()
    assert not causes()
    rig.api.submit_task(
        "operator", "new-task", rig.intent, body=rig.s0.body_ref["body_id"]
    )
    rig.until(lambda: rig.s0.activations)


def test_reevaluation_precedes_retry_debit_and_freeze(rig, example, monkeypatch):
    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    event, _ = fail_phase(rig, example, "event.retry")
    rig.driver.run_until_idle()
    review = rig.monitor.publish(rig.task, review_event(rig, example), deliver=False)
    rig.inbox.ingest("monitor.local", rig.task, review)
    assert rig.store.one("SELECT 1 FROM node_fences")
    release(rig, event)
    rig.s1.cancel_finish = True
    rig.until(lambda: rig.recovery.settled(rig.task, 1))
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT count(*) FROM attempts")[0] == 1
    assert not rig.store.one("SELECT 1 FROM retry_budgets")
    measure = rig.world.measure

    def allow(task, rev, predicate, params):
        return (
            rig.world.fact("TRUE")
            if predicate == "core/reevaluate@1"
            else measure(task, rev, predicate, params)
        )

    monkeypatch.setattr(rig.world, "measure", allow)
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert rig.store.one("SELECT used FROM retry_budgets")[0] == 1


def test_recorded_protection_and_failure_keys_survive_reopen(rig, example):
    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    event, _ = fail_phase(rig, example, "event.saved")
    rig.driver.run_until_idle()
    # Exercise the stored-key change with actual saved rows from each table.
    rig.store.db.executescript("""
        CREATE TABLE saved_fences AS SELECT body,rid,cause FROM resource_fences;
        DROP TABLE resource_fences;
        ALTER TABLE saved_fences RENAME TO resource_fences;
        CREATE TABLE saved_failures AS SELECT event,slot,task,rev,node,inv,kind,failure,fp,missing,protection,at,publisher,digest,state FROM rearm_failures;
        DROP TABLE rearm_failures;
        ALTER TABLE saved_failures RENAME TO rearm_failures;
    """)
    rig.restart()
    assert (
        rig.store.one(
            "SELECT cause_type FROM resource_fences WHERE cause=?",
            (event["protection_ref"],),
        )[0]
        == "PROTECTION"
    )
    assert (
        rig.store.one("SELECT brief FROM rearm_failures")[0]
        == event["detection"]["phase_contexts"][0]["brief_id"]
    )


def test_restart_schedules_outstanding_idle_protection(rig, example):
    task = rig.start()
    event = example("event.baseline-fall-idle")
    event["scope"].update(task_id=task, resource_ids=["RH"])
    rig.inbox.ingest("s0.local", task, rig.s0.protect(event))
    rig.api.cancel_task("operator", task, "stop")
    rig.driver.run_until_idle()
    assert rig.store.one("SELECT due FROM resource_fences")[0] > rig.clock.now().t
    rig.s0.protected.clear()
    rig.s0.protection_epoch += 1
    rig.restart()
    rig.driver.run_until_idle()
    assert not rig.store.one("SELECT 1 FROM resource_fences")
