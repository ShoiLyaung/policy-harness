def test_contact_channel_is_the_precondition(rig, monkeypatch):
    context = rig.world.context

    def measured(*args):
        ctx = context(*args)
        ctx.proofs.pop("generic/contact_evidence_available@2", None)
        return ctx

    monkeypatch.setattr(rig.world, "context", measured)
    rig.start()
    rig.driver.run_until_idle()
    assert len(rig.s0.activations) == 1


def test_unavailable_measured_contact_channel_blocks_dispatch(rig):
    sensor = next(
        s for s in rig.s0.profile["sensors"] if s["sensor_id"] == "right.hand.force"
    )
    sensor["available"] = False
    rig.start()
    rig.driver.run_until_idle()
    assert (
        rig.api.query_task("operator", rig.task)["nodes"][0]["gap"]["reason"]
        == "resolver/contact_channel"
    )
    assert not rig.s0.activations
    sensor["available"] = True
    rig.until(lambda: rig.s0.activations)
