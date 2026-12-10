import json
from collections.abc import Mapping

from ...binding import CardPins
from ...canonical import jcs_bytes, sha256_digest
from ...contracts.errors import LocalContractError
from ...contracts.operations import Valid
from ...contracts.registry import ContractRegistry
from ...model import Document
from ...s1.client import CoreExecutionClient

PHYSICAL_BODY = "physical-body@1"
PHYSICAL_PREDICATES = {"generic/mounted_on@1", "generic/contact_evidence_available@2"}


class Registry(CardPins):
    def __init__(
        self,
        contracts: ContractRegistry,
        bundles: Document | None = None,
        *,
        embodiment_namespaces: Mapping[str, frozenset[str]] | None = None,
    ) -> None:
        super().__init__(contracts, bundles)
        self._namespaces = dict(embodiment_namespaces or {})
        self._namespaces.setdefault(PHYSICAL_BODY, frozenset())
        self._bodies: dict[str, bytes] = {}
        self._kinds: dict[str, bytes] = {}

    def register_body(self, body: Document) -> None:
        """Revalidate changed discovery data before it can qualify a call."""
        body_id = body.get("body_id")
        if not isinstance(body_id, str):
            raise LocalContractError("expected a body identifier")
        encoded = jcs_bytes(body)
        if self._bodies.get(body_id) == encoded:
            return
        self.contracts.validate("./schemas/body-profile.schema.json", body)
        profiles = set(body.get("embodiment_profiles", [PHYSICAL_BODY]))
        if not profiles <= self._namespaces.keys():
            raise LocalContractError("unknown embodiment profile")
        namespaces = {ns for name in profiles for ns in self._namespaces[name]}
        kinds = [row["kind"] for row in body["resources"]]
        kinds.extend(k for sensor in body["sensors"] for k in sensor["information"])
        kinds.extend(k for mode in body["s0_profiles"] for k in mode["scope_kinds"])
        for kind in kinds:
            namespace, sep, _ = kind.partition("/")
            if sep:
                if namespace not in namespaces and not namespace.startswith("x-"):
                    raise LocalContractError("undeclared kind namespace")
            elif PHYSICAL_BODY not in profiles:
                raise LocalContractError("physical vocabulary requires physical-body@1")
        if PHYSICAL_BODY in profiles:
            self._validate_physical_sensors(body)
        elif any(
            condition["id"] in PHYSICAL_PREDICATES
            for combination in body["compatible_combinations"]
            for condition in combination["conditions"]
        ):
            raise LocalContractError("physical condition outside physical-body@1")
        self._bodies[body_id] = encoded

    @staticmethod
    def _validate_physical_sensors(body: Document) -> None:
        axes = {r["resource_id"]: set(r["axes"]) for r in body["resources"]}
        for resource in body["resources"]:
            if (
                not set(resource.get("axis_roles", {}).values())
                <= axes[resource["resource_id"]]
            ):
                raise LocalContractError("axis role outside its resource")
        for sensor in body["sensors"]:
            for channel in sensor.get("channels", []):
                measured = channel.get("measured_resource_id", sensor["resource_id"])
                if measured not in axes or (
                    "axis_id" in channel and channel["axis_id"] not in axes[measured]
                ):
                    raise LocalContractError("unknown measured resource or axis")
                bounds = channel["range"]
                if bounds["min"] > bounds["max"]:
                    raise LocalContractError("inverted channel range")
                fit = channel.get("calibration_model", {}).get("fit", {})
                if "r2" in fit and "r2_min" in fit and fit["r2"] <= fit["r2_min"]:
                    raise LocalContractError("fit below declared minimum")

    @staticmethod
    def supports_semantics(body: Document, semantics: Document) -> bool:
        if PHYSICAL_BODY in body.get("embodiment_profiles", [PHYSICAL_BODY]):
            return True
        contact = semantics.get("contact", {"regime": "NONE", "payload": "NONE"})
        return contact == {"regime": "NONE", "payload": "NONE"} and not any(
            pred["id"] in PHYSICAL_PREDICATES for pred in semantics["preconditions"]
        )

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
