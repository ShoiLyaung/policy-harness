from policy_harness.canonical import sha256_digest
from policy_harness.modules.resolver import Authorization, Catalog, ResolverHandle
from policy_harness.modules.resolver.authorization import DeploymentAuthorization
from policy_harness.modules.resolver.registry import Registry


class Plugin:
    dynamic_binding = True

    def configure(self, builder):
        rig = builder.rig
        # The static simulation has its own card revision and deployment grant.
        if not rig.original_pick:
            rig.configure_static()
        if not hasattr(rig, "auth"):
            needs = [
                n
                for c in rig.cards.values()
                for n in c["monitoring_requirements"]["needs"]
            ]
            rig.auth = DeploymentAuthorization(
                frozenset(
                    (
                        rig.s0.body_ref["body_id"],
                        rig.s0.body_ref["profile_revision"],
                        c["schema_digest"],
                    )
                    for c in rig.cards.values()
                    if "unknown_payload" not in c["capability_id"]
                ),
                frozenset(n["kind_id"] for n in needs),
                frozenset(
                    b["value"]
                    for n in needs
                    for b in n["argument_bindings"]
                    if b["argument"].endswith("policy_ref")
                ),
            )
        builder.settings.options.provide(Authorization, rig.auth)
        builder.bindings.provide(Catalog, Registry(rig.contracts))

    def connected(self, rig, handles):
        rig.resolver = handles.require(ResolverHandle)
        rig.registry = rig.resolver.registry
        for kind in rig.auth.clause_kinds:
            name = kind.split("/")[1].split("@")[0]
            artifact = {"simulation_rule": kind, "version": 1}
            rig.registry.register_kind(
                {
                    **rig.kind_template,
                    "kind_id": kind,
                    "argument_schema_ref": "monitoring-clause-kinds.schema.json#/$defs/"
                    + name,
                    "evaluator_ref": {
                        "revision": "sim.1",
                        "digest": sha256_digest(artifact),
                    },
                },
                artifact,
            )


def plugin():
    return Plugin()
