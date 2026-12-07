from collections.abc import Callable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Protocol

from .model import Document
from .runtime import Key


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
    feedback: tuple[Document, ...] = ()
    replans: int = 0
    replan_budget: int = 2
    capabilities: tuple[Document, ...] = ()
    last_cause: Document | None = None


@dataclass(frozen=True)
class Halt:
    reason: str


PlanResult = PlanGraph | Halt


SnapshotBuilder = Key[Callable[[str, int, Document], Snapshot]]("snapshot_builder")


class Planner(Protocol):
    def request(self, snapshot: Snapshot) -> Future[PlanResult]: ...
    def poll(self, ticket: Future[PlanResult]) -> PlanResult | None: ...


class FixedPlanner:
    def __init__(self, graphs: Mapping[int, PlanResult]) -> None:
        self.graphs = graphs

    def request(self, snapshot: Snapshot) -> Future[PlanResult]:
        ticket: Future[PlanResult] = Future()
        ticket.set_result(
            self.graphs.get(snapshot.revision, Halt("no graph for revision"))
        )
        return ticket

    def poll(self, ticket: Future[PlanResult]) -> PlanResult | None:
        return ticket.result() if ticket.done() else None


class ThreadPlanner:
    def __init__(self, plan: Callable[[Snapshot], PlanResult]) -> None:
        self.plan = plan
        self.worker = ThreadPoolExecutor(max_workers=1)

    def request(self, snapshot: Snapshot) -> Future[PlanResult]:
        return self.worker.submit(self.plan, snapshot)

    def poll(self, ticket: Future[PlanResult]) -> PlanResult | None:
        return ticket.result() if ticket.done() else None

    def close(self) -> None:
        self.worker.shutdown(cancel_futures=True)
