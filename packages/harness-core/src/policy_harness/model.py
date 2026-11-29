"""Values shared by the host API, graph driver and protocol boundary."""

from dataclasses import dataclass
from typing import Any

from .runtime import Stamp

Document = dict[str, Any]


def stamp(value: Stamp, delta_ns: int = 0) -> Document:
    result: Document = {"t": value.t + delta_ns, "clock_domain": value.clock_domain}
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
