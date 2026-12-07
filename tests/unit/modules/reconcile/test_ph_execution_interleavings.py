import pytest
from policy_harness.audit import trace

from ...fakes.faults import lost


@pytest.mark.parametrize("conflicting_last", [False, True])
def test_duplicate_resource_rows_cannot_prove_absence(
    rig, monkeypatch, conflicting_last
):
    rig.start()
    rig.s1.faults["createExecution"].append(("before", lost()))
    rig.driver.run_until_idle()
    snapshot = rig.s0.snapshot

    def conflicting():
        result = snapshot()
        row = next(r for r in result["resources"] if r["resource_id"] == "RA")
        claim = {"execution_id": "old", "access": "DRIVE", "generation": 7}
        result["resources"].insert(
            len(result["resources"]) if conflicting_last else 0,
            {**row, "owner": "old", "active_claims": [claim]},
        )
        return result

    monkeypatch.setattr(rig.s0, "snapshot", conflicting)
    rig.reconcile.absence.excludes_prior = lambda inv, body: True
    rig.clock.advance(2_000_000_000)
    rig.driver.run_until_idle()
    assert tuple(rig.store.one("SELECT state,view FROM attempts")) == (
        "RECONCILING",
        "UNKNOWN",
    )
    assert not any(r["kind"] == "absence_proven" for r in trace(rig.store, rig.task))


@pytest.mark.parametrize("reply_kind", ["stale", "conflict"])
def test_cancel_unapplied_reads_yield_lane(rig, reply_kind):
    from policy_harness.canonical import jcs_bytes
    from policy_harness.s1.port import RawReply

    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.start()
    rig.until(
        lambda: rig.store.one("SELECT latest FROM attempts WHERE latest IS NOT NULL")
    )
    a = rig.store.one("SELECT * FROM attempts")
    record = rig.store.execution(a)
    rig.s1.faults["cancelExecution"].append(("after", lost()))
    rig.api.cancel_task("operator", rig.task, "stop")
    rig.driver.run_until_idle()
    if reply_kind == "stale":
        record["revision"] -= 1
    else:
        record["progress"] = {"phase": "different", "observed_at": record["updated_at"]}
    rig.s1.faults["getExecution"].append(
        ("before", RawReply(200, "application/json", jcs_bytes(record)))
    )
    rig.clock.advance(rig.settings.poll_ns)
    assert rig.lanes.run("core.cancel_read")
    assert rig.store.one("SELECT due FROM cancel_intents")[0] > rig.clock.now().t
    assert not rig.lanes.run("core.cancel_read")
    if reply_kind == "conflict":
        rig.clock.advance(rig.settings.poll_ns)
        assert not rig.lanes.run("core.cancel_read")
