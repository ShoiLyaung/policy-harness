import json

from .canonical import jcs_bytes, schema_digest
from .contracts.registry import ContractRegistry
from .model import Blocked, Wire


def _closed_refs(schema: object) -> None:
    if isinstance(schema, dict):
        for key, value in schema.items():
            if key in ("$ref", "$dynamicRef") and not str(value).startswith("#"):
                raise ValueError("external embedded schema reference is not pinned")
            _closed_refs(value)
    elif isinstance(schema, list):
        for item in schema:
            _closed_refs(item)


class Registry:
    def __init__(self, contracts: ContractRegistry) -> None:
        self.contracts = contracts
        self._cards: dict[str, bytes] = {}
        self._current: dict[str, str] = {}

    def register(self, card: Wire) -> None:
        self.contracts.validate("./schemas/capability.schema.json", card)
        digest = schema_digest(card)
        if card["schema_digest"] != digest:
            raise ValueError("capability digest mismatch")
        for field in ("parameter_schema", "result_schema"):
            _closed_refs(card[field])
        self._cards[digest] = jcs_bytes(card)
        self._current[card["capability_id"]] = digest

    def get(self, capability: str) -> Wire:
        if capability not in self._current:
            raise Blocked(
                "CAPABILITY_UNAVAILABLE", "capability is not published", capability
            )
        return self.pinned(self._current[capability])

    def pinned(self, digest: str) -> Wire:
        card: Wire = json.loads(self._cards[digest])
        return card
