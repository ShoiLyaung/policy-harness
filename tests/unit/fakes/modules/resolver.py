from policy_harness.modules.resolver import Catalog
from policy_harness.modules.resolver.registry import Registry


class Plugin:
    def configure(self, builder):
        builder.bindings.provide(Catalog, Registry(builder.rig.contracts))

    def connected(self, rig, handles):
        rig.registry = handles.require(Catalog)


def plugin():
    return Plugin()
