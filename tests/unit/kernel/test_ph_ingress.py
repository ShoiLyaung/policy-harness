from unittest.mock import Mock

from policy_harness.contracts.registry import ContractRegistry
from policy_harness.harness import Harness
from policy_harness.kernel import HarnessModule, Kernel, LaneSpec
from policy_harness.ports import Ports


def with_observations(rig, ingest):
    rig.driver.kernel = Kernel(
        [LaneSpec("source", "ingress", 10, ingest), *rig.driver.lanes()], ()
    )


def test_pre_can_send_cancel_under_exclusive_ingress(tmp_path, contracts, clock, port):
    stops = []
    observations = list(range(25))

    def bind(services, registrar):
        registrar.lanes.extend(
            (
                LaneSpec(
                    "source",
                    "ingress",
                    10,
                    lambda turn: observations.pop(0) is not None,
                ),
                LaneSpec("stop", "pre", 50, lambda turn: stops.append(True) is None),
            )
        )

    ports = Ports(Mock(), Mock(), Mock(), port, clock, ContractRegistry.load(contracts))
    module = HarnessModule("probe", 0, (), bind=bind)
    harness = Harness.open(tmp_path / "core.sqlite", ports, modules=(module,))
    try:
        for _ in range(2):
            assert harness.driver.step()
        assert len(stops) == 2 and observations
    finally:
        harness.close()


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
