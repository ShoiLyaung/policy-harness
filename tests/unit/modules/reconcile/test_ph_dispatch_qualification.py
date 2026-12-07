from policy_harness.canonical import jcs_bytes
from policy_harness.s1.port import RawReply

from ...fakes.modules.reconcile import running


def test_operator_stop_sends_first_post_while_quarantined(rig):
    a = running(rig)
    conflict = rig.store.execution(a)
    conflict["progress"] = {
        "phase": "conflicting",
        "observed_at": conflict["updated_at"],
    }
    wrong = RawReply(200, "application/json", jcs_bytes(conflict))
    rig.s1.faults["getExecution"].extend([("before", wrong)] * 4)
    rig.clock.advance(rig.settings.poll_ns)
    assert (
        rig.lanes.run("core.poll")
        and rig.store.one("SELECT view FROM attempts")[0] == "QUARANTINED"
    )
    rig.api.cancel_task("operator", rig.task, "stop")
    assert (
        rig.store.one("SELECT state FROM cancel_intents WHERE inv=?", (a["inv"],))[0]
        == "READY"
    )
    rig.driver.run_until_idle()
    intents = rig.store.rows("SELECT key,payload FROM cancel_intents")
    posts = [r for r in rig.s1.calls if r.op == "cancelExecution"]
    assert len(posts) == len(intents) == 1
    assert (posts[0].headers["idempotency-key"], posts[0].body) == tuple(intents[0])
    assert rig.s1.executions[a["eid"]]["state"] == "STOPPING"
