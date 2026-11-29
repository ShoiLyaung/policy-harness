from dataclasses import dataclass

from .authorization import DeploymentAuthorization
from .canonical import sha256_digest
from .context import Context
from .evidence import by_resource
from .model import Blocked, Wire, stamp
from .plan import PlanNode
from .registry import Registry
from .runtime import Clock, is_fresh


@dataclass(frozen=True)
class BoundCall:
    card: Wire
    fields: Wire


class Resolver:
    def __init__(
        self,
        registry: Registry,
        authorization: DeploymentAuthorization,
        clock: Clock,
        max_age_ns: int = 250_000_000,
    ) -> None:
        self.registry = registry
        self.authorization = authorization
        self.clock = clock
        self.max_age_ns = max_age_ns

    def resolve(
        self, task: Wire, node: PlanNode, ctx: Context, tokens: dict[str, str]
    ) -> BoundCall:
        card = self.registry.get(node.capability)
        body = {key: ctx.body[key] for key in ("body_id", "profile_revision")}
        self.authorization.require(
            task["principal"],
            body["body_id"],
            body["profile_revision"],
            card["schema_digest"],
        )
        if card["interaction"] != "EXECUTION" or card["semantics"][
            "composition"
        ] not in ("ATOMIC", "PROVIDER_COMPOSITE"):
            raise Blocked("BLOCKED", "capability is not executable")
        self.registry.contracts.compile(card["parameter_schema"]).validate(node.params)
        profiles = {p["profile_id"] for p in ctx.body["s0_profiles"]}
        if not profiles.issuperset(card["body_requirements"]["required_profiles"]):
            raise Blocked("BLOCKED", "body profile requirements unmet")
        profile = next(
            (p for p in card["limits"]["safety_profiles"] if p in profiles), None
        )
        if profile is None:
            raise Blocked("BLOCKED", "missing safety profile")
        live = ctx.evidence
        if (
            live.get("body_ref") != body
            or live["availability"] != "AVAILABLE"
            or live["boot_fenced"]
            or not is_fresh(stamp(live["captured_at"]), self.max_age_ns, self.clock)
        ):
            raise Blocked("NEED_EVIDENCE", "current body snapshot required")
        resources = by_resource(ctx.body["resources"])
        current = by_resource(live["resources"])
        bindings = []
        handoffs = []
        for role in card["semantics"]["resources"]:
            rid = ctx.roles.get(role["role"])
            if rid is None and not role["required"]:
                continue
            if (
                rid is None
                or rid not in current
                or resources.get(rid, {}).get("kind") != role["kind"]
            ):
                raise Blocked("BLOCKED", "unbound resource role")
            row = current[rid]
            if row["protection_ids"] or row["active_claims"] or row["stable"] != "TRUE":
                raise Blocked("BLOCKED", "resource not settled")
            if role["access"] in ("DEPEND", "TAKEOVER"):
                if rid not in tokens or (
                    role["access"] == "TAKEOVER" and row["dependent_execution_ids"]
                ):
                    raise Blocked(
                        "BLOCKED", "missing handoff or conflicting dependency"
                    )
                handoffs.append(tokens[rid])
            bindings.append(
                {"role": role["role"], "resource_id": rid, "access": role["access"]}
            )
        intent = task["intent"]
        target = intent["target"]
        if (
            node.params.get("target_id", target) != target
            or target in intent["forbidden"]
        ):
            raise Blocked("BLOCKED", "excluded target")
        entity_ids = [
            node.params[k] for k in card["semantics"]["grounding"]["target_params"]
        ]
        if any(
            e not in ctx.entities
            or not is_fresh(
                stamp(ctx.entities[e]["observed_at"]), self.max_age_ns, self.clock
            )
            for e in [*entity_ids, *intent["forbidden"]]
        ):
            raise Blocked("NEED_EVIDENCE", "entity binding missing or stale")
        refs = [live["measured_state_ref"]]
        for predicate in card["semantics"]["preconditions"]:
            if predicate["id"] == "generic/mounted_on@1":
                child, parent = (ctx.roles.get(role, "") for role in predicate["args"])
                if resources.get(child, {}).get("parent_resource_id") != parent:
                    raise Blocked("BLOCKED", "mounted resource mismatch")
            else:
                key = sha256_digest(
                    [body, card["schema_digest"], bindings, node.params, predicate]
                )
                evidence = ctx.qualifications.get(key)
                if (
                    evidence is None
                    or evidence.truth != "TRUE"
                    or evidence.revision != task["revision"]
                    or evidence.predicate != key
                    or evidence.target != target
                    or not is_fresh(evidence.captured, self.max_age_ns, self.clock)
                ):
                    raise Blocked(
                        "NEED_EVIDENCE", "missing scoped precondition evidence"
                    )
                refs.append(evidence.ref)
        fields = {
            "protocol_version": "1.0.0",
            "task_id": task["id"],
            "goal_revision": task["revision"],
            "plan_node_id": node.id,
            "capability_ref": {
                k: card[k]
                for k in (
                    "provider_id",
                    "capability_id",
                    "capability_revision",
                    "schema_digest",
                )
            },
            "body_ref": body,
            "params": node.params,
            "bindings": bindings,
            "targets": [ctx.entities[e] for e in entity_ids],
            "forbidden_targets": [ctx.entities[e] for e in intent["forbidden"]],
            "observation_refs": list(dict.fromkeys(refs)),
            "timeout": {
                k: card["limits"][k] for k in ("max_runtime_ms", "start_within_ms")
            },
            "safety": {
                "constraints": {},
                "expected_protection_epoch": live["protection_epoch"],
                "profile_id": profile,
            },
        }
        if handoffs:
            fields["handoff_refs"] = handoffs
        return BoundCall(card, fields)
