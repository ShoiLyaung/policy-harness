from policy_harness.modules.reconcile import AbsencePolicy, ReconcileHandle


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(AbsencePolicy, None)

    def connected(self, rig, handles):
        rig.reconcile = handles.require(ReconcileHandle)


def plugin():
    return Plugin()
