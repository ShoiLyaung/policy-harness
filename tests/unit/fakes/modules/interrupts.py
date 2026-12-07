from policy_harness.modules.interrupts import (
    BaselineRules,
    Identities,
    Inbound,
    InboxHandle,
    Intents,
)
from policy_harness.modules.interrupts.replay import ConfirmedIntent


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(Inbound, builder.rig.monitor)
        builder.bindings.provide(Intents, builder.rig.inputs)
        builder.settings.options.provide(
            Identities, {"monitor.local": "MONITOR", "s0.local": "S0"}
        )
        builder.settings.options.provide(BaselineRules, frozenset({"baseline/fall@1"}))

    def connected(self, rig, handles):
        rig.inbox = handles.require(InboxHandle)
        for stream in (("monitor.local", rig.monitor.boot), ("s0.local", "ctrl.1")):
            if not rig.store.one(
                "SELECT 1 FROM producer_cursors WHERE producer=? AND boot=?", stream
            ):
                rig.inbox.register_stream(*stream, baseline=0)


def plugin():
    return Plugin()


def confirm(rig, task):
    rig.inputs.records[task, "operator", 1] = ConfirmedIntent(
        task, "operator", 1, "obs.blue", rig.intent
    )


def segment(rig, task, example):
    rig.monitor.sequence = 2
    msg = rig.monitor.publish(
        task, example("observation.utterance-new-request"), deliver=False
    )
    rig.inbox.ingest("monitor.local", task, msg)
