from dataclasses import dataclass
from typing import Literal, Protocol

from .model import Document
from .runtime import Clock, Stamp, is_fresh

Truth = Literal["TRUE", "FALSE", "UNKNOWN"]


@dataclass(frozen=True)
class Measurement:
    id: str
    source: str
    captured_at: Stamp
    frame: str
    units: str
    value: Truth
    valid: bool = True

    def usable(self, clock: Clock, age_ms: int) -> bool:
        return bool(
            self.valid
            and self.id
            and self.source
            and self.frame
            and self.units
            and is_fresh(self.captured_at, age_ms * 1_000_000, clock)
        )


@dataclass(frozen=True)
class Context:
    body: Document
    snapshot: Document
    roles: dict[str, str]
    entities: dict[str, Document]
    tokens: dict[str, str]
    # Independently measured preconditions, scoped to the revision and role bindings.
    proofs: dict[str, Measurement]
    observation_refs: tuple[str, ...]


class World(Protocol):
    def context(
        self, body: str, task: str, revision: int, intent: Document
    ) -> Context: ...
    def measure(
        self, task: str, revision: int, predicate: str, params: Document
    ) -> Measurement: ...
