from collections.abc import Callable

from ...context import Context, Measurement
from ...contracts.errors import LocalContractError
from ...evidence import resource_index
from ...model import Document, GapReport
from ...plan import PlanNode
from ...ports import BoundCall
from ...runtime import Clock, Stamp, is_fresh
from .authorization import DeploymentAuthorization
from .registry import Registry


def _contact(profile: Document, resource: Document, selector: Document) -> bool:
    for sensor in profile["sensors"]:
        if (
            sensor["resource_id"] != resource["resource_id"]
            or selector["information_kind"] not in sensor["information"]
        ):
            continue
        if any(
            sensor.get(k) != selector[k]
            for k in (
                "available",
                "measurement_method",
                "sensing_location",
                "contact_localization",
            )
        ):
            continue
        channels = {c["channel_id"]: c for c in sensor.get("channels", [])}
        if all(
            cid in channels
            and channels[cid]["axis_id"]
            == resource.get("axis_roles", {}).get(selector["channel_axis_roles"][cid])
            and all(
                channels[cid][actual] == selector[expected]
                for actual, expected in (
                    ("range", "raw_range"),
                    ("units", "raw_units"),
                    ("quantity", "quantity"),
                    ("raw_type", "raw_type"),
                )
            )
            for cid in selector["channel_ids"]
        ):
            return True
    return False


class Resolver:
    def __init__(
        self,
        registry: Registry,
        authority: DeploymentAuthorization,
        clock: Clock,
        age_ms: int = 250,
    ) -> None:
        self.registry, self.authority, self.clock, self.age_ms = (
            registry,
            authority,
            clock,
            age_ms,
        )

    def resolve(
        self, node: PlanNode, ctx: Context, intent: Document
    ) -> BoundCall | GapReport:
        body = ctx.body

        def blocked(reason: str, status: str = "CONDITIONAL") -> GapReport:
            return GapReport(status, reason, node.capability, body["body_id"])

        try:
            self.registry.register_body(body)
        except LocalContractError:
            return blocked("resolver/body_profile")
        card = self.registry.find(node.capability)
        if card is None:
            return blocked("resolver/capability_unavailable", "CAPABILITY_UNAVAILABLE")
        if not self.authority.permits(
            body["body_id"], body["profile_revision"], card["schema_digest"]
        ):
            return blocked("resolver/unauthorized", "UNAUTHORIZED")
        for gate in node.gates:
            measured = ctx.proofs.get(gate)
            if (
                measured is None
                or measured.value != "TRUE"
                or not measured.usable(self.clock, self.age_ms)
            ):
                return blocked("resolver/gate_evidence")
        semantics = card["semantics"]
        if not self.registry.supports_semantics(body, semantics):
            return blocked("resolver/embodiment_profile")
        if card["interaction"] != "EXECUTION" or semantics["composition"] not in (
            "ATOMIC",
            "PROVIDER_COMPOSITE",
        ):
            return blocked("resolver/composition")
        profiles = {p["profile_id"] for p in body["s0_profiles"]}
        if not set(card["body_requirements"]["required_profiles"]) <= profiles:
            return blocked("resolver/body_profile")
        if not set(card["body_requirements"]["resource_kinds"]) <= {
            r["kind"] for r in body["resources"]
        }:
            return blocked("resolver/resource_kind")
        try:
            self.registry.validate_payload(card["parameter_schema"], node.params)
            resources = {r["resource_id"]: r for r in body["resources"]}
            bindings = []
            handoffs = []
            for role in semantics["resources"]:
                name = role["role"]
                if not role["required"] and name not in ctx.roles:
                    continue
                rid = ctx.roles[name]
                if resources[rid]["kind"] != role["kind"]:
                    return blocked("resolver/resource_kind")
                bindings.append(
                    {"role": name, "resource_id": rid, "access": role["access"]}
                )
                if role["access"] in ("DEPEND", "TAKEOVER"):
                    handoffs.append(ctx.tokens[rid])
            for info in semantics["information"]:
                if not info["required"] or info["source_role"] not in ctx.roles:
                    continue
                rid = ctx.roles[info["source_role"]]
                if not any(
                    sensor["resource_id"] == rid
                    and sensor["available"]
                    and info["kind"] in sensor["information"]
                    for sensor in body["sensors"]
                ):
                    return blocked("resolver/information_kind")
            snapshot = ctx.snapshot
            self.registry.contracts.validate(
                "./schemas/common.schema.json#/$defs/CoreEvidence", snapshot
            )
            if (
                snapshot.get("availability") != "AVAILABLE"
                or snapshot["boot_fenced"]
                or snapshot["body_ref"]
                != {k: body[k] for k in ("body_id", "profile_revision")}
                or not is_fresh(
                    Stamp.from_wire(snapshot["captured_at"]),
                    self.age_ms * 1_000_000,
                    self.clock,
                )
            ):
                return blocked("resolver/body_evidence")
            live = resource_index(snapshot["resources"])
            if live is None:
                return blocked("resolver/ambiguous_body_evidence")
            for b in bindings:
                state = live[b["resource_id"]]
                if state["protection_ids"] or (
                    b["access"] in ("DRIVE", "TAKEOVER")
                    and (state["active_claims"] or state["dependent_execution_ids"])
                ):
                    return blocked("resolver/resource_busy")
            for pred in semantics["preconditions"]:
                args = pred["args"]
                if pred["id"] == "generic/mounted_on@1":
                    if (
                        resources[ctx.roles[args[0]]].get("parent_resource_id")
                        != ctx.roles[args[1]]
                    ):
                        return blocked("resolver/mount")
                elif pred["id"] == "generic/contact_evidence_available@2":
                    if not _contact(body, resources[ctx.roles[args[0]]], args[1]):
                        return blocked("resolver/contact_channel")
                    sample = ctx.proofs.get(pred["id"])
                    if sample is not None and (
                        sample.value != "TRUE"
                        or not sample.usable(self.clock, self.age_ms)
                    ):
                        return blocked("resolver/contact_sample")
                else:
                    proof = ctx.proofs[pred["id"]]
                    if (
                        not proof.usable(self.clock, self.age_ms)
                        or proof.value != "TRUE"
                    ):
                        return blocked("resolver/precondition")
            targets = [
                ctx.entities[node.params[key]]
                for key in semantics["grounding"]["target_params"]
            ]
            forbidden = [ctx.entities[e] for e in intent["forbidden_targets"]]
            if {x["entity_id"] for x in targets} & set(intent["forbidden_targets"]):
                return blocked("resolver/forbidden_target")
            if len({e["scene_id"] for e in targets + forbidden}) > 1:
                return blocked("resolver/scene_conflict")
            for entity in targets + forbidden:
                self.registry.contracts.validate(
                    "./schemas/common.schema.json#/$defs/EntityRef", entity
                )
                if not is_fresh(
                    Stamp.from_wire(entity["observed_at"]),
                    self.age_ms * 1_000_000,
                    self.clock,
                ):
                    return blocked("resolver/stale_entity")
            if not ctx.observation_refs:
                return blocked("resolver/missing_evidence")
            profile = next(
                p for p in card["limits"]["safety_profiles"] if p in profiles
            )
            inv: Document = {
                "protocol_version": card["protocol_version"],
                "params": node.params,
                "bindings": bindings,
                "body_ref": snapshot["body_ref"],
                "targets": targets,
                "forbidden_targets": forbidden,
                "capability_ref": {
                    k: card[k]
                    for k in (
                        "provider_id",
                        "capability_id",
                        "capability_revision",
                        "schema_digest",
                    )
                },
                "timeout": {
                    k: card["limits"][k] for k in ("start_within_ms", "max_runtime_ms")
                },
                "observation_refs": list(ctx.observation_refs),
                "safety": {
                    "profile_id": profile,
                    "expected_protection_epoch": snapshot["protection_epoch"],
                    "constraints": {},
                },
            }
            if handoffs:
                inv["handoff_refs"] = handoffs
            clauses = [
                self._clause(n, inv, ctx)
                for n in card.get("monitoring_requirements", {}).get("needs", [])
            ]
            return BoundCall(
                card, inv, tuple(clauses), frozenset(), self.registry.bundles
            )
        except (LookupError, LocalContractError, StopIteration) as exc:
            return blocked(f"resolver/binding: {exc}")

    def compatible(
        self,
        ctx: Context,
        inv: Document,
        peers: list[Document],
        measure: Callable[[str, Document], Measurement],
    ) -> bool:
        """Match overlapping physical bindings against one approved body combination."""
        incoming = {(b["resource_id"], b["access"]) for b in inv["bindings"]}
        active = {
            (r["resource_id"], c["access"])
            for r in ctx.snapshot["resources"]
            for c in r["active_claims"]
        }
        for peer in peers:
            if peer["body_ref"] != inv["body_ref"]:
                return False
            active.update((b["resource_id"], b["access"]) for b in peer["bindings"])
        if not active:
            return True
        resources = {r["resource_id"]: r for r in ctx.body["resources"]}
        used = incoming | active
        if any(rid not in resources for rid, _ in used):
            return False
        axes = {rid: set(resources[rid]["axes"]) for rid, _ in used}
        writers = {rid for rid, access in used if access in ("DRIVE", "TAKEOVER")}
        for left, laccess in incoming:
            for right, raccess in active:
                if (
                    laccess in ("DRIVE", "TAKEOVER") or raccess in ("DRIVE", "TAKEOVER")
                ) and (left == right or axes[left].intersection(axes[right])):
                    return False

        def relevant(rid: str, access: str) -> bool:
            if access != "OBSERVE":
                return True
            # Only an uncontended shared observation can be omitted. A camera
            # mounted on a moving or mechanically coupled resource needs approval.
            resource = resources[rid]
            domain = resource.get("coupling_domain")
            return any(
                resource.get("parent_resource_id") == w
                or (domain and domain == resources[w].get("coupling_domain"))
                for w in writers
            )

        if not any(relevant(*pair) for pair in active) or not any(
            relevant(*pair) for pair in incoming
        ):
            return True
        scope = {pair for pair in used if relevant(*pair)}
        for combo in ctx.body["compatible_combinations"]:
            declared = {(b["resource_id"], b["access"]) for b in combo["bindings"]}
            if (
                not declared <= used
                or {pair for pair in declared if relevant(*pair)} != scope
            ):
                continue
            for pred in combo["conditions"]:
                sample = ctx.proofs.get(pred["id"]) if not pred["args"] else None
                if sample is None:
                    sample = measure(
                        pred["id"],
                        {
                            "args": pred["args"],
                            "body_ref": inv["body_ref"],
                            "combination_id": combo["combination_id"],
                            "bindings": combo["bindings"],
                        },
                    )
                if sample.value != "TRUE" or not sample.usable(self.clock, self.age_ms):
                    break
            else:
                return True
        return False

    def _clause(self, need: Document, inv: Document, ctx: Context) -> Document:
        if need["kind_id"] not in self.authority.clause_kinds:
            raise LocalContractError("unregistered clause kind")
        args = {}
        for b in need["argument_bindings"]:
            name, source = b["argument"], b["source"]
            if source == "CONSTANT":
                value = b["value"]
                if name.endswith("policy_ref") and value not in self.authority.policies:
                    raise LocalContractError("unapproved clause policy")
            elif source == "TARGET":
                entity = ctx.entities[inv["params"][b["selector"].removeprefix("$.")]]
                value = [entity] if b["cardinality"] == "MANY" else entity
            elif source == "FORBIDDEN_TARGETS":
                value = inv["forbidden_targets"]
            elif source == "PARAM":
                value = inv["params"][b["selector"].removeprefix("$.")]
            else:
                raise LocalContractError("unsupported monitoring binding")
            args[name] = value
        if args.get("evidence_mode") == "VALIDATED_FORCE":
            raise LocalContractError(
                "absolute force requires a scoped validation record verifier"
            )
        self.registry.clause_arguments(need["kind_id"], args)
        return {
            "clause_id": need["slot"],
            "kind_id": need["kind_id"],
            "arguments": args,
            "resource_ids": [ctx.roles[r] for r in need["resource_roles"]],
            "evidence_selectors": [
                ctx.roles[r] if r != "invocation" else r for r in need["evidence_roles"]
            ],
            "applicability": "phase.active",
            **{
                k: need[k]
                for k in ("required", "on_coverage_loss", "arming_grace_policy_ref")
                if k in need
            },
        }
