import pytest
from policy_harness.contracts.errors import LocalContractError


def test_uncommitted_stop_never_reaches_transport(rig):
    rig.s1.auto_finish = False
    rig.start_frozen()
    rig.dispatch.send()
    a = rig.store.one("SELECT * FROM attempts")
    with rig.store.transaction() as tx:
        tx.ensure_cancel(a["inv"], a["eid"])
        intent = rig.store.one("SELECT * FROM cancel_intents")
        with pytest.raises(LocalContractError):
            rig.client.cancel(a["eid"], intent["payload"], key=intent["key"])
        tx.db.rollback()
    assert not rig.store.one("SELECT 1 FROM cancel_intents")
    assert not rig.s1.cancel_keys and not any(
        r.op == "cancelExecution" for r in rig.s1.calls
    )
