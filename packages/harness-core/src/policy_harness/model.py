"""Shared domain records for the in-process Core."""

from dataclasses import asdict, dataclass
from typing import Any, Literal

from .runtime import Clock, Stamp

Wire = dict[str, Any]
Truth = Literal["TRUE", "FALSE", "UNKNOWN"]


def timestamp(clock: Clock) -> Wire:
    return {k: v for k, v in asdict(clock.now()).items() if v is not None}


def stamp(value: Wire) -> Stamp:
    return Stamp(**value)


@dataclass(frozen=True)
class GapReport:
    status: str
    reason: str
    capability_id: str


class Blocked(ValueError):
    def __init__(self, status: str, reason: str, capability_id: str = "") -> None:
        self.gap = GapReport(status, reason, capability_id)
        super().__init__(reason)
