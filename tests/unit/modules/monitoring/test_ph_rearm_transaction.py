import json

import pytest
from policy_harness.kernel import HarnessModule
from policy_harness.modules.monitoring import module
from policy_harness.modules.monitoring.rearm import fingerprint
from policy_harness.ports import AppliedProtection

from ...fakes.faults import SimulatedCrash


@pytest.fixture
def applied():
    return set()


@pytest.fixture
def rig_modules(applied):
    def bind(services, registrar):
        registrar.query(AppliedProtection, lambda db, key: key in applied)

    return module(), HarnessModule("protection_input", 0, (), bind=bind)


def test_group_debit_and_retry_freeze_commit_together(rig, applied, monkeypatch):
    source = rig.start_frozen()
    inv = json.loads(rig.store.one("SELECT payload FROM outbox")[0])
    task, node, iid = source["task"], source["node"], source["inv"]
    body = inv["body_ref"]["body_id"]
    kind, failure = "generic/motion_envelope@1", "GRACE_EXPIRED"
    fp = fingerprint(inv, (), [])
    with rig.store.transaction() as tx:
        tx.fence_outbox(task, iid)
        tx.withdraw_frozen(task, inv=iid)
        tx.db.executemany(
            "INSERT INTO rearm_failures(event,brief,slot,task,rev,node,inv,kind,failure,fp,missing,protection,digest,state) "
            "VALUES(?, 'brief.sim', 'motion', ?, 1, ?, ?, ?, ?, ?, '[]', ?, ?, 'PENDING')",
            [
                (
                    event,
                    task,
                    node,
                    iid,
                    kind,
                    failure,
                    fp,
                    "protect." + event,
                    inv["capability_ref"]["schema_digest"],
                )
                for event in ("event.one", "event.two")
            ],
        )
    applied.add((task, body, "event.one", "protect.event.one"))
    assert not rig.budgets.step()
    applied.add((task, body, "event.two", "protect.event.two"))
    before = list(rig.store.db.iterdump())

    def power_cut(point):
        if point == "before_attempt_commit":
            assert rig.store.one("SELECT used FROM retry_budgets")[0] == 1
            assert rig.store.one("SELECT count(*) FROM outbox")[0] == 2
            raise SimulatedCrash

    with monkeypatch.context() as patch:
        patch.setattr(rig.faults, "cut", power_cut)
        with pytest.raises(SimulatedCrash):
            rig.budgets.step()
    assert list(rig.store.db.iterdump()) == before
    assert rig.budgets.step()
    assert not rig.budgets.step()
    assert [tuple(r) for r in rig.store.rows("SELECT * FROM retry_budgets")] == [
        (task, node, kind, failure, 1)
    ]
    assert [r[0] for r in rig.store.rows("SELECT state FROM rearm_failures")] == [
        "REARMED"
    ] * 2
    assert [
        tuple(r)
        for r in rig.store.rows(
            "SELECT number,state FROM attempts JOIN outbox USING(inv) ORDER BY number"
        )
    ] == [(1, "BLOCKED"), (2, "FROZEN")]
