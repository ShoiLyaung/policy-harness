from policy_harness.modules.monitoring.briefs import Scheduler, Sink, Timing


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(Sink, builder.rig.monitor)
        builder.settings.options.provide(Timing, (2_000_000, 8_000_000))

    def connected(self, rig, handles):
        rig.briefs = handles.require(Scheduler)


def plugin():
    return Plugin()
