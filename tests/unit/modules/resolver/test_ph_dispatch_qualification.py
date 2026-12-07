from dataclasses import replace

import pytest
from policy_harness.model import GapReport


@pytest.fixture
def original_pick():
    return True


@pytest.mark.parametrize(
    "quality", ["false", "unknown", "stale", "invalid", "missing_provenance"]
)
def test_contact_sample_must_qualify_when_present(rig, quality):
    signal = rig.world.fact(
        {"false": "FALSE", "unknown": "UNKNOWN"}.get(quality, "TRUE")
    )
    if quality == "stale":
        rig.clock.advance(300_000_000)
    if quality == "invalid":
        signal = replace(signal, valid=False)
    if quality == "missing_provenance":
        signal = replace(signal, source="")

    node = rig.planner.graphs[1].nodes[0]
    ctx = rig.world.context("", "", 1, rig.intent)
    ctx.proofs["generic/contact_evidence_available@2"] = signal
    result = rig.resolver.resolve(node, ctx, rig.intent)
    assert isinstance(result, GapReport) and result.reason == "resolver/contact_sample"
