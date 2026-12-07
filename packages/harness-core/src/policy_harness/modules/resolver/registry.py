import json

from ...binding import CardPins
from ...canonical import jcs_bytes, sha256_digest
from ...contracts.errors import LocalContractError
from ...contracts.operations import Valid
from ...contracts.registry import ContractRegistry
from ...model import Document
from ...s1.client import CoreExecutionClient


class Registry(CardPins):
    def __init__(
        self, contracts: ContractRegistry, bundles: Document | None = None
    ) -> None:
        super().__init__(contracts, bundles)
        self._kinds: dict[str, bytes] = {}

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
