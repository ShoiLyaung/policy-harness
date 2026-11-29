from dataclasses import dataclass
from typing import Protocol

from .model import Truth, Wire
from .runtime import Stamp


@dataclass(frozen=True)
class Observation:
    ref: str
    source: str
    captured: Stamp
    target: str
    revision: int
    predicate: str
    truth: Truth


@dataclass(frozen=True)
class Context:
    body: Wire
    evidence: Wire
    roles: dict[str, str]
    entities: dict[str, Wire]
    # Authenticated deployment evaluators attest to a specific predicate and its bound arguments.
    qualifications: dict[str, Observation]


class ContextSource(Protocol):
    def snapshot(self, task: Wire) -> Context: ...
    def observe(self, task: Wire, predicate: str) -> Observation | None: ...
    def controller_record(self, ref: str) -> Wire | None: ...
