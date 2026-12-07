import pytest


@pytest.fixture
def rig_modules():
    return ("recovery",)


def test_terminal_history_keeps_unsettled_resources_fenced(rig):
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

    rig.until(lambda: fenced() == {"RA", "RH"})
    rig.s0.protected.clear()
    rig.clock.advance(10_000_000)
    assert rig.driver.step()
    assert fenced() == {"RA", "RH"}
