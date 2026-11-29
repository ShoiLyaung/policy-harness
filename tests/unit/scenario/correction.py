from policy_harness.inbox import ConfirmedIntent
from policy_harness.plan import FixedPlanner

from .loader import graph, load_case


def start_red(rig, path, *, frozen=False):
    case = load_case(path, "A02")
    rig.planner = FixedPlanner(
        {1: graph(case, rig.cards, "cup.red"), 2: graph(case, rig.cards, "cup.blue", 2)}
    )
    rig.s1.auto_finish = False
    rig.start()
    if frozen:
        rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE state='FROZEN'"))
    else:
        rig.until(lambda: bool(rig.s0.activations))
    return case


def confirmation(rig):
    return ConfirmedIntent(
        rig.task,
        "operator",
        1,
        "obs.asr.01",
        {
            "target_id": "cup.blue",
            "forbidden_targets": ["cup.red"],
            "predicate": "sim/supported@1",
        },
    )


def correction(rig, example, *, deliver=True):
    obs = example("observation.utterance-new-request")
    obs["observation_id"] = "obs.asr.01"
    obs["utterance"]["transcript"] = "Use the blue cup"
    obs = rig.monitor.publish(rig.task, obs, deliver=deliver)
    event = example("event.user-correction-interrupt")
    a = rig.store.one(
        "SELECT a.*,b.id FROM attempts a JOIN briefs b USING(inv) ORDER BY a.rowid LIMIT 1"
    )
    eid = a["eid"]
    event["scope"].update(task_id=rig.task, execution_ids=[eid] if eid else [])
    event["detection"]["phase_contexts"][0].update(
        task_id=rig.task,
        plan_node_id=a["node"],
        brief_id=a["id"],
        invocation_id=a["inv"],
        execution_id=eid,
    )
    if not eid:
        del event["detection"]["phase_contexts"][0]["execution_id"]
    event["interrupt"]["affected_execution_ids"] = [eid] if eid else []
    event = rig.monitor.publish(rig.task, event, deliver=deliver)
    rig.inputs.records[(rig.task, "operator", 1)] = confirmation(rig)
    return obs, event
