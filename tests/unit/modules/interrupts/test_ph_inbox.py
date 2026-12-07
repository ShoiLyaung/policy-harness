def test_inbox_baseline_needs_correlated_receipt(rig, example):
    rig.start()
    event = example("event.baseline-fall-idle")
    event["scope"]["task_id"] = rig.task
    receipt = rig.s0.protect(event)
    rig.inbox.ingest(
        "monitor.local", rig.task, rig.monitor.publish(rig.task, event, deliver=False)
    )
    rig.inbox.ingest("s0.local", rig.task, {**receipt, "event_ref": "another.event"})
    assert rig.store.one("SELECT 1 FROM resource_fences WHERE rid='*'")


def test_runtime_writes_use_immediate_transactions(rig):
    statements = []
    rig.store.db.set_trace_callback(statements.append)
    rig.inbox.register_stream("monitor.local", "another.boot", 0)
    rig.start()
    rig.until(lambda: rig.api.query_task("operator", rig.task)["state"] == "SUCCESS")
    with rig.store.transaction() as tx:
        tx.event(rig.task, "probe", {})
    active = False
    for sql in statements:
        command = sql.strip().split()[0].upper()
        if command == "BEGIN":
            assert sql == "BEGIN IMMEDIATE"
            active = True
        elif command in ("COMMIT", "ROLLBACK"):
            active = False
        elif command in ("INSERT", "UPDATE", "DELETE", "REPLACE"):
            assert active, sql
    assert not active
