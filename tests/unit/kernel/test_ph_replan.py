import json

from ..fakes.faults import lost


def status(rig):
    return rig.api.query_task("operator", rig.task)


def test_cancel_running_execution_retries_same_request_and_settles(rig):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    rig.api.cancel_task("operator", rig.task, "stop")
    intent = rig.store.one("SELECT * FROM cancel_intents")
    assert intent["requested_at"] == rig.clock.now().t
    assert intent["key"] != rig.store.one("SELECT key FROM outbox")[0]
    rig.s1.faults["cancelExecution"].append(("before", lost()))
    assert rig.driver.step()
    rig.restart()
    rig.until(lambda: status(rig)["state"] == "CANCEL_SETTLED")
    sends = [r for r in rig.s1.calls if r.op == "cancelExecution"]
    assert [(r.headers["idempotency-key"], r.body) for r in sends] == [
        (intent["key"], intent["payload"])
    ] * 2
    assert (
        json.loads(rig.store.one("SELECT receipt FROM cancel_intents")[0])["cancel"][
            "state"
        ]
        == "ACCEPTED"
    )
