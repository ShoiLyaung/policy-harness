from policy_harness.modules.monitoring.briefs import Scheduler, Sink, Timing
from policy_harness.modules.monitoring.rearm import (
    BudgetHandle,
    DeploymentPolicy,
    Policy,
)


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(Sink, builder.rig.monitor)
        builder.settings.options.provide(Timing, (2_000_000, 8_000_000))

        rig = builder.rig
        builder.bindings.provide(
            Policy,
            DeploymentPolicy(
                {c["schema_digest"]: "sim.rearm" for c in rig.cards.values()},
                {"sim.rearm": 1},
                rig.world.changes.get,
            ),
        )

    def connected(self, rig, handles):
        rig.budgets = handles.require(BudgetHandle)
        rig.briefs = handles.require(Scheduler)


def plugin():
    return Plugin()
