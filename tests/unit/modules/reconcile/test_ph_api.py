import pytest


def test_cancel_withdraws_frozen_and_checks_identity(rig):
    rig.start_frozen()
    for principal, key in [("", "key"), ("operator", "")]:
        with pytest.raises(ValueError):
            rig.api.cancel_task(principal, rig.task, key)
    rig.api.cancel_task("operator", rig.task, "stop")
    assert rig.store.one("SELECT state FROM attempts")[0] == "BLOCKED"
    assert not rig.store.one("SELECT 1 FROM cancel_intents")
