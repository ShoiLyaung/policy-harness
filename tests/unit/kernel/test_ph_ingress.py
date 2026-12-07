from policy_harness.kernel import Kernel, LaneSpec


def with_observations(rig, ingest):
    rig.driver.kernel = Kernel(
        [LaneSpec("source", "ingress", 10, ingest), *rig.driver.lanes()], ()
    )


def test_pre_can_send_cancel_under_exclusive_ingress(rig):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    rig.api.cancel_task("operator", rig.task, "stop")
    observations = list(range(25))
    with_observations(rig, lambda turn: observations.pop(0) is not None)
    for _ in range(2):
        assert rig.driver.step()
    assert rig.s1.cancel_keys and observations


def test_cooperative_observations_allow_ready_dispatch_and_verification(rig):
    def ingest(turn):
        turn.ingress_yields = True
        return True

    rig.start()
    with_observations(rig, ingest)
    for _ in range(30):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.step()
        if rig.api.query_task("operator", rig.task)["state"] == "SUCCESS":
            break
    assert rig.api.query_task("operator", rig.task)["state"] == "SUCCESS"
    assert len(rig.s0.activations) == 1
