import pytest


def test_brief_sink_oserror_leaves_attempt_unsent(rig):
    rig.start()

    def offline():
        raise OSError("brief sink offline")

    rig.monitor.on_push = offline
    for _ in range(3):
        with pytest.raises(OSError, match="brief sink offline"):
            rig.driver.run_until_idle()
        assert rig.store.one("SELECT state FROM attempts")[0] == "FROZEN"
        rig.clock.advance(rig.briefs.period)
    assert not any(r.op == "createExecution" for r in rig.s1.calls)
