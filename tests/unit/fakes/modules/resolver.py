from copy import deepcopy
from dataclasses import replace

from policy_harness.canonical import schema_digest, sha256_digest
from policy_harness.modules.resolver import Authorization, Catalog, ResolverHandle
from policy_harness.modules.resolver.authorization import DeploymentAuthorization
from policy_harness.modules.resolver.registry import Registry
from policy_harness.plan import PlanGraph


class Plugin:
    dynamic_binding = True

    def configure(self, builder):
        rig = builder.rig
        if not hasattr(rig, "auth"):
            if builder.modules == {"resolver"} and not rig.original_pick:
                pick = rig.planner.graphs[1].nodes[0]
                card = deepcopy(rig.cards[pick.capability])
                card.update(
                    capability_id="sim.acquire_object",
                    capability_revision="simulation.unmonitored.1",
                    monitoring_requirements={"needs": []},
                )
                card["schema_digest"] = schema_digest(card)
                rig.cards[card["capability_id"]] = card
                pick = replace(pick, capability=card["capability_id"])
                rig.planner.graphs[1] = PlanGraph((pick,), pick.id)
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
        builder.bindings.provide(
            Catalog,
            Registry(
                rig.contracts,
                embodiment_namespaces=getattr(rig, "embodiment_namespaces", {}),
            ),
        )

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
