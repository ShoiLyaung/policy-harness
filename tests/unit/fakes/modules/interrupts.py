from policy_harness.modules.interrupts import (
    Identities,
    Inbound,
    InboxHandle,
)


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(Inbound, builder.rig.monitor)
        builder.settings.options.provide(
            Identities, {"monitor.local": "MONITOR"}
        )

    def connected(self, rig, handles):
        rig.inbox = handles.require(InboxHandle)
        stream = ("monitor.local", rig.monitor.boot)
        if not rig.store.one(
            "SELECT 1 FROM producer_cursors WHERE producer=? AND boot=?", stream
        ):
            rig.inbox.register_stream(*stream, baseline=0)


def plugin():
    return Plugin()
