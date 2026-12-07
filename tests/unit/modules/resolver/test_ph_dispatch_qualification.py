from dataclasses import replace

import pytest


@pytest.fixture
def original_pick():
    return True


@pytest.mark.parametrize(
    "quality", ["false", "unknown", "stale", "invalid", "missing_provenance"]
)
def test_contact_sample_must_qualify_when_present(rig, monkeypatch, quality):
    context = rig.world.context
    signal = rig.world.fact(
        {"false": "FALSE", "unknown": "UNKNOWN"}.get(quality, "TRUE")
    )
    if quality == "stale":
        rig.clock.advance(300_000_000)
    if quality == "invalid":
        signal = replace(signal, valid=False)
    if quality == "missing_provenance":
        signal = replace(signal, source="")

    def sample(*args):
        ctx = context(*args)
        ctx.proofs["generic/contact_evidence_available@2"] = signal
        return ctx

    monkeypatch.setattr(rig.world, "context", sample)
    rig.start()
    rig.driver.run_until_idle()
    assert not rig.s0.activations and not rig.monitor.messages
