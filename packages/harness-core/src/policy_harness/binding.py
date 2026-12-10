from __future__ import annotations

import json
from dataclasses import dataclass
from sqlite3 import Row
from typing import Any

from referencing import Registry as SchemaResources
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012

from .canonical import jcs_bytes, schema_digest, sha256_digest
from .contracts.errors import LocalContractError
from .contracts.registry import ContractRegistry, Validator
from .evidence import resource_index
from .kernel import Guard
from .model import Document, GapReport
from .plan import PlanNode
from .ports import BoundCall, Candidate, Permit, Ports, Sending
from .runtime import Key, Stamp, is_fresh
from .store.sqlite import Tx


def _resources(bundles: Document) -> SchemaResources[Any]:
    resources: SchemaResources[Any] = SchemaResources()
    for urn, schema in bundles.items():
        if urn != "urn:" + sha256_digest(schema):
            raise LocalContractError("embedded bundle digest mismatch")
        resources = resources.with_resource(urn, DRAFT202012.create_resource(schema))
    return resources


def _check_refs(root: Document, resources: SchemaResources[Any]) -> None:
    resolver = resources.resolver_with_root(DRAFT202012.create_resource(root))

    def visit(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if key in ("$ref", "$dynamicRef"):
                    if not isinstance(item, str) or not item.startswith(
                        ("#", "urn:sha256:")
                    ):
                        raise LocalContractError(
                            "unavailable embedded schema dependency"
                        )
                    try:
                        resolver.lookup(item)
                    except Unresolvable as error:
                        raise LocalContractError(
                            "unresolved embedded schema reference"
                        ) from error
                else:
                    visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    visit(root)


class CardPins:
    def __init__(
        self, contracts: ContractRegistry, bundles: Document | None = None
    ) -> None:
        self.contracts = contracts
        self.bundles: Document = json.loads(jcs_bytes(bundles or {}))
        self.resources = _resources(self.bundles)
        for schema in self.bundles.values():
            _check_refs(schema, self.resources)
        self._pins: dict[str, bytes] = {}
        self._live: dict[str, str] = {}

    def register(self, card: Document) -> None:
        self.contracts.validate("./schemas/capability.schema.json", card)
        digest = schema_digest(card)
        if card["schema_digest"] != digest:
            raise LocalContractError("capability digest mismatch")
        for field in ("parameter_schema", "result_schema"):
            _check_refs(card[field], self.resources)
        self._pins[digest] = jcs_bytes(card)
        self._live[card["capability_id"]] = digest

    def find(self, capability: str) -> Document | None:
        digest = self._live.get(capability)
        return self.pinned(digest) if digest else None

    def candidates(self) -> tuple[Document, ...]:
        return tuple(self.summary(self._live[name]) for name in sorted(self._live))

    def summary(self, digest: str) -> Document:
        card = self.pinned(digest)
        return {
            "capability_id": card["capability_id"],
            "revision": card["capability_revision"],
            "schema_digest": digest,
            "effects": [effect["predicate"] for effect in card["semantics"]["effects"]],
            "description": card["description"],
        }

    def pinned(self, digest: str) -> Document:
        return dict(json.loads(self._pins[digest]))

    def validate_payload(
        self, schema: Document, value: Document, bundles: Document | None = None
    ) -> None:
        resources = self.resources if bundles is None else _resources(bundles)
        Validator(schema, resources).validate(value)


@dataclass(frozen=True)
class StaticProfile:
    body_id: str
    profile_revision: str
    card: Document
    card_digest: str
    roles: dict[str, str]
    clauses: tuple[Document, ...] = ()


StaticProfiles = Key[tuple[StaticProfile, ...]]("static_profiles")
StaticClosure = Key[Document]("static_closure")


class StaticBinding(Guard):
    def __init__(
        self,
        ports: Ports,
        profiles: tuple[StaticProfile, ...],
        closure: Document,
        age_ms: int,
    ) -> None:
        self.ports, self.age_ms = ports, age_ms
        self.pins = CardPins(ports.contracts, closure)
        self.profiles: dict[
            tuple[str, str, str], tuple[str, dict[str, str], tuple[Document, ...]]
        ] = {}
        for profile in profiles:
            if profile.card_digest != profile.card["schema_digest"]:
                raise LocalContractError("unapproved static card digest")
            self.pins.register(profile.card)
            key = (
                profile.body_id,
                profile.profile_revision,
                profile.card["capability_id"],
            )
            if key in self.profiles:
                raise ValueError("ambiguous static binding")
            self.profiles[key] = (
                profile.card_digest,
                dict(profile.roles),
                tuple(json.loads(jcs_bytes(list(profile.clauses)))),
            )

    def candidates(self, body: str) -> tuple[Document, ...]:
        digests = {entry[0] for key, entry in self.profiles.items() if key[0] == body}
        return tuple(self.pins.summary(digest) for digest in sorted(digests))

    def compatible(self, tx: Tx, bound: BoundCall, exclude_inv: str) -> bool:
        # Static profiles can share read-only sensor observations. Moving or
        # unresolved peers need the resolver's full body-combination policy.
        peers = tx.rows(
            "SELECT a.state,a.view,o.frozen,o.payload FROM attempts a JOIN tasks t USING(task) "
            "JOIN outbox o USING(inv) WHERE t.body=? AND a.inv!=? AND "
            "(a.state IN ('CREATE_POSSIBLY_SENT','RECONCILING','DISPATCHED','VERIFY') OR a.view='QUARANTINED')",
            (bound.invocation["body_ref"]["body_id"], exclude_inv),
        )
        if not peers:
            return True
        return self.observes_only(bound.invocation) and all(
            peer["state"] in ("DISPATCHED", "VERIFY")
            and peer["view"] == "CURRENT"
            and not peer["frozen"]
            and self.observes_only(json.loads(peer["payload"]))
            for peer in peers
        )

    @staticmethod
    def observes_only(invocation: Document) -> bool:
        return bool(invocation["bindings"]) and all(
            b["access"] == "OBSERVE" for b in invocation["bindings"]
        )

    def admit(self, tx: Tx, c: Candidate, b: BoundCall) -> bool:
        return self.compatible(tx, b, "")

    def allow_send(
        self, tx: Tx, s: Sending, b: BoundCall | GapReport, permit: Permit
    ) -> bool:
        return isinstance(b, BoundCall) and self.compatible(
            tx,
            b,
            s.attempt["inv"] if s.after_handoff else "",
        )

    def resolve(
        self, task: Row, node: PlanNode, *, exclude_inv: str = ""
    ) -> BoundCall | GapReport:
        intent = json.loads(task["intent"])
        ctx = self.ports.world.context(task["body"], task["task"], task["rev"], intent)
        snap, body = ctx.snapshot, ctx.body
        gap = GapReport(
            "CONDITIONAL", "harness/static_binding", node.capability, task["body"]
        )
        profile = self.profiles.get(
            (task["body"], body.get("profile_revision", ""), node.capability)
        )
        if profile is None:
            return GapReport(
                "CAPABILITY_UNAVAILABLE",
                "harness/unconfigured",
                node.capability,
                task["body"],
            )
        digest, roles, clauses = profile
        card = self.pins.pinned(digest)
        semantics = card["semantics"]
        try:
            self.ports.contracts.validate(
                "./schemas/common.schema.json#/$defs/CoreEvidence", snap
            )
            self.ports.contracts.validate("./schemas/body-profile.schema.json", body)
            body_ref = {k: body[k] for k in ("body_id", "profile_revision")}
            resources = {r["resource_id"]: r for r in body["resources"]}
            profiles = {p["profile_id"] for p in body["s0_profiles"]}
            if (
                body_ref["body_id"] != task["body"]
                or snap["body_ref"] != body_ref
                or snap["availability"] != "AVAILABLE"
                or snap["boot_fenced"]
                or not is_fresh(
                    Stamp.from_wire(snap["captured_at"]),
                    self.age_ms * 1_000_000,
                    self.ports.clock,
                )
                or card["interaction"] != "EXECUTION"
                or semantics["composition"] not in ("ATOMIC", "PROVIDER_COMPOSITE")
                or not set(card["body_requirements"]["required_profiles"]) <= profiles
                or not set(card["body_requirements"]["resource_kinds"])
                <= {r["kind"] for r in resources.values()}
                or not ctx.observation_refs
            ):
                return gap
            self.pins.validate_payload(card["parameter_schema"], node.params)
            needs = card.get("monitoring_requirements", {}).get("needs", [])
            if [(c["clause_id"], c["kind_id"]) for c in clauses] != [
                (n["slot"], n["kind_id"]) for n in needs
            ]:
                return gap
            for gate in (*node.gates, *(p["id"] for p in semantics["preconditions"])):
                proof = ctx.proofs[gate]
                if proof.value != "TRUE" or not proof.usable(
                    self.ports.clock, self.age_ms
                ):
                    return gap
            live = resource_index(snap["resources"])
            # Read-only observations may share claimed sensors; anything
            # else waits until the body holds no claims at all.
            observes = all(
                role["access"] == "OBSERVE"
                for role in semantics["resources"]
                if role["required"] or role["role"] in roles
            )
            if live is None or any(
                r["dependent_execution_ids"] or (r["active_claims"] and not observes)
                for r in live.values()
            ):
                return gap
            bindings = []
            for role in semantics["resources"]:
                if not role["required"] and role["role"] not in roles:
                    continue
                rid = roles[role["role"]]
                if (
                    resources[rid]["kind"] != role["kind"]
                    or live[rid]["protection_ids"]
                    or role["access"] in ("DEPEND", "TAKEOVER")
                ):
                    return gap
                bindings.append(
                    {"role": role["role"], "resource_id": rid, "access": role["access"]}
                )
            claims = [c for r in live.values() for c in r["active_claims"]]
            if claims and (
                not self.observes_only({"bindings": bindings})
                or any(c["access"] != "OBSERVE" for c in claims)
            ):
                return gap
            targets = [
                ctx.entities[node.params[k]]
                for k in semantics["grounding"]["target_params"]
            ]
            forbidden = [ctx.entities[k] for k in intent["forbidden_targets"]]
            if {e["entity_id"] for e in targets}.intersection(
                intent["forbidden_targets"]
            ) or len({e["scene_id"] for e in targets + forbidden}) > 1:
                return gap
            for entity in targets + forbidden:
                self.ports.contracts.validate(
                    "./schemas/common.schema.json#/$defs/EntityRef", entity
                )
                if not is_fresh(
                    Stamp.from_wire(entity["observed_at"]),
                    self.age_ms * 1_000_000,
                    self.ports.clock,
                ):
                    return gap
            inv = {
                "protocol_version": card["protocol_version"],
                "params": node.params,
                "bindings": bindings,
                "body_ref": body_ref,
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
                    "profile_id": next(
                        p for p in card["limits"]["safety_profiles"] if p in profiles
                    ),
                    "expected_protection_epoch": snap["protection_epoch"],
                    "constraints": {},
                },
            }
            return BoundCall(card, inv, clauses, frozenset(), self.pins.bundles)
        except (LookupError, LocalContractError, StopIteration):
            return gap


def validate_payload(schema: Document, value: Document, closure: Document) -> None:
    Validator(schema, _resources(closure)).validate(value)
