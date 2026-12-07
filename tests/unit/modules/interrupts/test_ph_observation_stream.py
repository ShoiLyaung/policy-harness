def enqueue(rig, packet, count):
    for _ in range(count):
        rig.monitor.publish(
            rig.task, {**packet, "observation_id": f"obs.{rig.monitor.sequence}"}
        )


def test_observation_burst_allows_cancel_within_two_steps(rig, example):
    rig.s1.auto_finish = False
    rig.start()
    rig.until(lambda: rig.s0.activations)
    rig.api.cancel_task("operator", rig.task, "stop")
    enqueue(rig, example("observation.utterance-new-request"), 25)
    for _ in range(2):
        assert rig.driver.step()
    assert len(rig.s1.cancel_keys) == 1


def test_stream_keeps_ready_node_live(rig, example):
    rig.start()
    packet = example("observation.utterance-new-request")
    for _ in range(20):
        enqueue(rig, packet, 33)
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.step()
        if rig.api.query_task("operator", rig.task)["state"] == "SUCCESS":
            break
    assert rig.api.query_task("operator", rig.task)["state"] == "SUCCESS"
    assert len(rig.s0.activations) == 1 and rig.monitor.pending


def test_interrupt_behind_observation_batch_fences_before_send(rig, example):
    rig.start_frozen()
    enqueue(rig, example("observation.utterance-new-request"), 50)
    event = example("event.baseline-fall-idle")
    event["scope"]["task_id"] = rig.task
    rig.monitor.publish(rig.task, event)
    for _ in range(3):
        rig.driver.step()
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")
    assert not rig.s0.activations


def test_continuous_pull_observations_yield_without_an_empty_poll(rig, example):
    rig.start()
    packet = example("observation.utterance-new-request")

    class Stream:
        def poll(self):
            message = rig.monitor.publish(
                rig.task,
                {**packet, "observation_id": f"obs.{rig.monitor.sequence}"},
                deliver=False,
            )
            return "monitor.local", rig.task, message

    rig.inbox.source = Stream()
    for _ in range(20):
        rig.clock.advance(rig.settings.poll_ns)
        rig.driver.step()
        if rig.api.query_task("operator", rig.task)["state"] == "SUCCESS":
            break
    assert rig.api.query_task("operator", rig.task)["state"] == "SUCCESS"
