import json
from typing import Any

from referencing import Registry as SchemaResources
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012

from .canonical import jcs_bytes, schema_digest, sha256_digest
from .contracts.errors import LocalContractError
from .contracts.operations import Valid
from .contracts.registry import ContractRegistry, Validator
from .model import Document
from .s1.client import CoreExecutionClient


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


class Registry:
    def __init__(
        self, contracts: ContractRegistry, bundles: Document | None = None
    ) -> None:
        self.contracts = contracts
        self.bundles: Document = json.loads(jcs_bytes(bundles or {}))
        self.resources = _resources(self.bundles)
        for schema in self.bundles.values():
            _check_refs(schema, self.resources)
        self._pins: dict[str, bytes] = {}
        self._kinds: dict[str, bytes] = {}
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

    def refresh(self, client: CoreExecutionClient) -> bool:
        health, cards = client.health(), client.capabilities()
        if not isinstance(health, Valid) or not isinstance(cards, Valid):
            return False
        service = health.value
        profiles = service["profiles"]
        if (
            service["status"] != "ok"
            or not isinstance(profiles, list)
            or "core-execution" not in profiles
        ):
            return False
        new = Registry(self.contracts, self.bundles)
        for card in cards.value:
            new.register(card)
        self._pins.update(new._pins)
        self._live = new._live
        return True

    def find(self, capability: str) -> Document | None:
        digest = self._live.get(capability)
        return self.pinned(digest) if digest else None

    def pinned(self, digest: str) -> Document:
        return dict(json.loads(self._pins[digest]))

    def validate_payload(
        self, schema: Document, value: Document, bundles: Document | None = None
    ) -> None:
        resources = self.resources if bundles is None else _resources(bundles)
        Validator(schema, resources).validate(value)

    def register_kind(self, descriptor: Document, artifact: Document) -> None:
        self.contracts.validate("./schemas/clause-kind.schema.json", descriptor)
        if descriptor["evaluator_ref"]["digest"] != sha256_digest(artifact):
            raise LocalContractError("unverified clause evaluator")
        raw = jcs_bytes(descriptor)
        if self._kinds.setdefault(descriptor["kind_id"], raw) != raw:
            raise LocalContractError("conflicting registered clause revision")

    def clause_arguments(self, kind: str, args: Document) -> None:
        if kind not in self._kinds:
            raise LocalContractError("missing pinned clause evaluator")
        descriptor = json.loads(self._kinds[kind])
        self.contracts.validate("./schemas/" + descriptor["argument_schema_ref"], args)
