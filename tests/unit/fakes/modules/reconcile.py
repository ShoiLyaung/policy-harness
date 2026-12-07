from policy_harness.modules.reconcile import AbsencePolicy, ReconcileHandle


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(AbsencePolicy, None)

    def connected(self, rig, handles):
        rig.reconcile = handles.require(ReconcileHandle)


def plugin():
    return Plugin()


def running(rig):
    rig.s1.auto_finish = rig.s1.cancel_finish = False
    rig.start()
    rig.until(lambda: rig.store.one("SELECT 1 FROM attempts WHERE latest IS NOT NULL"))
    return rig.store.one("SELECT * FROM attempts")
