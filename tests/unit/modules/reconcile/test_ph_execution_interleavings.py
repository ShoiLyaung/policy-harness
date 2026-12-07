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
