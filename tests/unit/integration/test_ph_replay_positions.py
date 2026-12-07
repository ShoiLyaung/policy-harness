import json
from dataclasses import replace

import pytest
from policy_harness.modules.interrupts.replay import ConfirmedIntent
from policy_harness.plan import FixedPlanner, PlanGraph

from ..fakes.modules.interrupts import confirm, segment
from ..scenario.correction import correction


def test_confirmation_and_body_read_cover_committed_replay_position(
    rig, example, monkeypatch
):
    pick = rig.planner.graphs[1].nodes[0]

    class FromIntent(FixedPlanner):
        def request(self, snapshot):
            node = replace(pick, params={"target_id": snapshot.intent["target_id"]})
            self.graphs[snapshot.revision] = PlanGraph((node,), node.id)
            return super().request(snapshot)

    rig.planner = FromIntent({})
    task = rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE state='FROZEN'"))
    key = ("monitor.local", rig.monitor.boot)
    rig.inbox.open_gap(task, *key, 3, 3)
    segment(rig, task, example)
    rig.inputs.records[task, "operator", 1] = ConfirmedIntent(
        task, "operator", 1, "evidence.red", rig.intent
    )
    reads = []
    context = rig.world.context

    def observed(body, task_id, rev, intent):
        if rig.api.query_task("operator", task_id)["state"] == "RESYNC":
            reads.append(
                (
                    rig.store.one("SELECT processed FROM resync_checkpoints")[0],
                    intent["target_id"],
                )
            )
        return context(body, task_id, rev, intent)

    monkeypatch.setattr(rig.world, "context", observed)

    def extend(point):
        if point == "before_checkpoint_commit" and rig.monitor.sequence == 3:
            rig.inbox.open_gap(task, *key, 3, 5)
            obs, event = correction(rig, example, deliver=False)
            rig.inbox.ingest(key[0], task, obs)
            rig.inbox.ingest(key[0], task, event)

    rig.faults.cut = extend
    rig.until(lambda: rig.s0.activations)
    assert [rig.s1.inputs[i]["params"]["target_id"] for i in rig.s0.activations] == [
        "cup.blue"
    ]
    assert reads == [(3, "cup.red"), (5, "cup.blue")]
    audit = json.loads(
        rig.store.one("SELECT payload FROM trace WHERE kind='resync_resumed'")[0]
    )
    assert audit["position"]["processed"] == audit["position"]["high_water"] == 5
    assert audit["intent_ref"] == "obs.asr.01"
    assert audit["measured_state_ref"] in json.loads(
        rig.store.one("SELECT evidence FROM resync_checkpoints")[0]
    )
    cp = rig.store.one("SELECT * FROM resync_checkpoints")
    assert cp["state"] == "ACTIVE" and "obs.asr.01" in json.loads(cp["evidence"])


@pytest.mark.parametrize("via_gap", [False, True], ids=["stream", "checkpoint"])
@pytest.mark.parametrize("field", ["predicate", "forbidden_targets"])
def test_invalid_confirmed_intent_cannot_advance_revision(rig, example, field, via_gap):
    task = rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts"))
    if via_gap:
        rig.inbox.open_gap(task, "monitor.local", rig.monitor.boot, 3, 3)
        segment(rig, task, example)
        confirm(rig, task)
    else:
        obs, event = correction(rig, example, deliver=False)
        rig.inbox.ingest("monitor.local", task, obs)
    record = rig.inputs.records[task, "operator", 1]
    rig.inputs.records[task, "operator", 1] = replace(
        record, intent={k: v for k, v in record.intent.items() if k != field}
    )
    if via_gap:
        rig.inbox.complete_gap()
    else:
        rig.inbox.ingest("monitor.local", task, event)
    assert rig.api.query_task("operator", task)["goal_revision"] == 1
    assert not rig.store.one("SELECT 1 FROM task_events WHERE kind='intent_confirmed'")
    assert not rig.s0.activations
