from concurrent.futures import Future
from dataclasses import dataclass
from typing import Protocol

from .model import Document


@dataclass(frozen=True)
class PlanNode:
    id: str
    capability: str
    params: Document
    effect: str
    depends: tuple[str, ...] = ()
    one_of: tuple[str, ...] = ()
    condition: str = ""
    gates: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, data: Document) -> "PlanNode":
        fields = data.copy()
        for key in ("depends", "one_of", "gates"):
            fields[key] = tuple(fields.get(key, ()))
        return cls(**fields)


@dataclass(frozen=True)
class PlanGraph:
    nodes: tuple[PlanNode, ...]
    terminal: str

    def __post_init__(self) -> None:
        available: set[str] = set()
        for node in self.nodes:
            if node.id in available or not {*node.depends, *node.one_of} <= available:
                raise ValueError("expected unique nodes in topological order")
            available.add(node.id)
        if self.terminal not in available:
            raise ValueError("missing terminal node")


@dataclass(frozen=True)
class Snapshot:
    task: str
    revision: int
    intent: Document


class Planner(Protocol):
    def request(self, snapshot: Snapshot) -> Future[PlanGraph]: ...
    def poll(self, ticket: Future[PlanGraph]) -> PlanGraph | None: ...
