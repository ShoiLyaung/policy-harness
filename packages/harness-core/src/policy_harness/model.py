"""Values shared by the host API, graph driver and protocol boundary."""

from dataclasses import dataclass
from typing import Any

from .contracts.errors import LocalContractError
from .contracts.registry import ContractRegistry
from .runtime import Stamp

Document = dict[str, Any]


def validate_intent(intent: Document, contracts: ContractRegistry) -> None:
    """Validate the goal predicate and entity identifiers consumed by Core."""
    if not isinstance(intent, dict) or not isinstance(
        intent.get("forbidden_targets"), list
    ):
        raise LocalContractError("intent requires an explicit forbidden_targets array")
    contracts.validate(
        "./schemas/common.schema.json#/$defs/PredicateRef",
        {"id": intent.get("predicate"), "args": []},
    )
    if "target_id" in intent:
        contracts.validate(
            "./schemas/common.schema.json#/$defs/Id", intent["target_id"]
        )
    for entity in intent["forbidden_targets"]:
        contracts.validate("./schemas/common.schema.json#/$defs/Id", entity)
    if intent.get("target_id") in intent["forbidden_targets"]:
        raise LocalContractError("target is explicitly forbidden")


def stamp(value: Stamp, delta_ns: int = 0) -> Document:
    ns = value.t + delta_ns
    if not 0 <= ns < 2**64:
        raise ValueError("timestamp outside uint64 range")
    result: Document = {"t": str(ns), "clock_domain": value.clock_domain}
    if value.uncertainty_ms is not None:
        result["uncertainty_ms"] = value.uncertainty_ms
    return result


@dataclass(frozen=True)
class TaskAccepted:
    task_id: str
    state: str = "ACCEPTED"


@dataclass(frozen=True)
class RevisionPending:
    goal_revision: int


@dataclass(frozen=True)
class GapReport:
    status: str
    reason: str
    capability: str
    body_id: str
