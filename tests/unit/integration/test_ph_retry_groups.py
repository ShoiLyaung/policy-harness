import pytest

from .test_ph_retry_budget import changed_observation, fail_phase, release


def failures(rig, example, extra_failure):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    event, _ = fail_phase(rig, example, "event.group")
    if extra_failure:
        packet = rig.monitor.pending[0][2]
        context = packet["detection"]["phase_contexts"][0]
        context["clause_ids"].append("motion_envelope")
        slots = packet["detection"]["clause_failures"]
        slots.append(
            {**slots[0], "clause_id": "motion_envelope", "failure": extra_failure}
        )
    rig.driver.run_until_idle()
    release(rig, event)
    return event


@pytest.mark.parametrize("extra", ["UNSUPPORTED", "GRACE_EXPIRED"])
def test_all_required_failures_authorize_one_retry(rig, example, extra):
    failures(rig, example, extra)
    for _ in range(5):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.run_until_idle()
    rows = rig.store.rows("SELECT state FROM rearm_failures")
    assert len(rows) == 2
    if extra == "UNSUPPORTED":
        assert len(rig.s0.activations) == 1
        assert not rig.store.one("SELECT 1 FROM retry_budgets")
    else:
        assert len(rig.s0.activations) == 2
        assert all(r["state"] == "REARMED" for r in rows)
        assert [r[0] for r in rig.store.rows("SELECT used FROM retry_budgets")] == [
            1,
            1,
        ]


def test_mismatched_fingerprint_waits_without_allocating(rig, example):
    rig.planner.graphs[2] = rig.planner.graphs[1]
    event = failures(rig, example, None)
    entity = rig.world.entities["cup.red"]
    entity["grounding"]["bbox"]["value"][0] += 3
    rig.until(lambda: rig.recovery.settled(rig.task, 1))
    before = rig.store.one("SELECT count(*) FROM id_allocations")[0]
    for _ in range(3):
        rig.budgets.step()
    assert rig.store.one("SELECT count(*) FROM id_allocations")[0] == before
    assert not rig.store.one("SELECT 1 FROM retry_budgets")
    rig.until(lambda: rig.api.query_task("operator", rig.task)["goal_revision"] == 2)
    row = rig.store.one("SELECT * FROM rearm_failures")
    obs = changed_observation(rig, row)
    assert rig.budgets.offer_change(
        event["event_id"], row["slot"], obs["observation_id"]
    )
    rig.until(lambda: len(rig.s0.activations) == 2)


def test_changed_evidence_can_arrive_before_settlement(rig, example):
    rig.s1.cancel_finish = False
    event = failures(rig, example, None)
    rig.clock.advance(rig.settings.poll_ns)
    row = rig.store.one("SELECT * FROM rearm_failures")
    assert row["state"] == "PENDING"
    obs = changed_observation(rig, row)
    assert rig.budgets.offer_change(
        event["event_id"], row["slot"], obs["observation_id"]
    )
    rig.driver.run_until_idle()
    assert len(rig.s0.activations) == 1
    rig.s1.cancel_finish = True
    rig.until(lambda: len(rig.s0.activations) == 2)
    assert not rig.store.one("SELECT 1 FROM retry_budgets")
