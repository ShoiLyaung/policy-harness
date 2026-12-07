import pytest


@pytest.fixture
def rig_modules():
    return ("recovery",)


def test_clearance_requires_a_signature_and_the_faulted_resource_scope(rig):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    (eid,) = rig.s1.executions
    rig.s1.finish(eid, "FAILED", ("RA", "RH"))

    def fenced():
        return {
            row["rid"]
            for row in rig.store.rows(
                "SELECT rid FROM resource_fences WHERE cause_type='EXECUTION' AND cause=?",
                (eid,),
            )
        }

    def recheck():
        rig.clock.advance(10_000_000)
        assert rig.recovery.step()

    rig.until(lambda: fenced() == {"RA", "RH"})
    unsigned = rig.s0.clear(eid, ["RA", "RH"])
    del unsigned["attestation"]
    recheck()
    assert fenced() == {"RA", "RH"}
    unsigned["attestation"] = "dW5zaWduZWQ="
    recheck()
    assert fenced() == {"RA", "RH"}
    rig.s0.clear(eid, ["RA", "E"])
    recheck()
    assert fenced() == {"RA", "RH"} and not rig.store.one("SELECT 1 FROM clearances")
    arm = rig.s0.clear(eid, ["RA"])
    recheck()
    assert fenced() == {"RH"} and not rig.recovery.settled(rig.task, 1)
    hand = rig.s0.clear(eid, ["RH"])
    recheck()
    assert not fenced() and rig.recovery.settled(rig.task, 1)
    assert [
        tuple(row)
        for row in rig.store.rows(
            "SELECT rid,record FROM clearances WHERE eid=? ORDER BY rid", (eid,)
        )
    ] == [("RA", arm["record_ref"]), ("RH", hand["record_ref"])]
