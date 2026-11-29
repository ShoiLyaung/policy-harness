import json
from urllib.parse import unquote

from .canonical import jcs_bytes, schema_digest
from .contracts.errors import LocalContractError
from .contracts.operations import Valid
from .contracts.registry import ContractRegistry
from .model import Document
from .s1.client import CoreExecutionClient


def _closure(root: Document, value: object) -> None:
    if isinstance(value, list):
        for item in value:
            _closure(root, item)
    elif isinstance(value, dict):
        if "$ref" in value:
            ref = value["$ref"]
            if not isinstance(ref, str) or not (ref == "#" or ref.startswith("#/")):
                raise LocalContractError("unavailable embedded schema dependency")
            target = root
            for key in unquote(ref[2:]).split("/") if ref != "#" else ():
                if not isinstance(target, dict) or key not in target:
                    raise LocalContractError("unresolved embedded schema reference")
                target = target[key.replace("~1", "/").replace("~0", "~")]
        for item in value.values():
            _closure(root, item)


class Registry:
    def __init__(self, contracts: ContractRegistry) -> None:
        self.contracts = contracts
        self._pins: dict[str, bytes] = {}
        self._live: dict[str, str] = {}

    def register(self, card: Document) -> None:
        self.contracts.validate("./schemas/capability.schema.json", card)
        digest = schema_digest(card)
        if card["schema_digest"] != digest:
            raise LocalContractError("capability digest mismatch")
        for field in ("parameter_schema", "result_schema"):
            _closure(card[field], card[field])
        self._pins[digest] = jcs_bytes(card)
        self._live[card["capability_id"]] = digest

    def refresh(self, client: CoreExecutionClient) -> bool:
        health, cards = client.health(), client.capabilities()
        if not isinstance(health, Valid) or not isinstance(cards, Valid):
            return False
        service = health.value
        profiles = service["profiles"]
        if service["status"] != "ok" or not isinstance(profiles, list) or "core-execution" not in profiles:
            return False
        new = Registry(self.contracts)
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
