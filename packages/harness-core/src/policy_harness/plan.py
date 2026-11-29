from collections.abc import Callable
from concurrent.futures import Executor as WorkerPool
from concurrent.futures import Future
from dataclasses import asdict, dataclass
from graphlib import TopologicalSorter
from typing import Protocol

from .model import Wire


@dataclass(frozen=True)
class PlanNode:
    id: str
    capability: str
    predicate: str
    params: Wire
    depends_on: tuple[str, ...] = ()
    depends_on_one_of: tuple[str, ...] = ()
    checkpoint: bool = False
    when: str | None = None
    internal_reconcile: bool = False


@dataclass(frozen=True)
class PlanGraph:
    nodes: tuple[PlanNode, ...]
    terminal: str
    goal_predicate: str

    def __post_init__(self) -> None:
        deps = {n.id: set(n.depends_on + n.depends_on_one_of) for n in self.nodes}
        ordered = tuple(TopologicalSorter(deps).static_order())
        if (
            len(deps) != len(self.nodes)
            or set(ordered) != deps.keys()
            or self.terminal not in deps
        ):
            raise ValueError("invalid plan graph")

    def encode(self) -> Wire:
        return asdict(self)

    @classmethod
    def decode(cls, graph: Wire) -> "PlanGraph":
        return cls(
            tuple(
                PlanNode(
                    **{
                        **n,
                        "depends_on": tuple(n["depends_on"]),
                        "depends_on_one_of": tuple(n["depends_on_one_of"]),
                    }
                )
                for n in graph["nodes"]
            ),
            graph["terminal"],
            graph["goal_predicate"],
        )


class Planner(Protocol):
    def request(self, snapshot: Wire) -> Future[PlanGraph]: ...


class FixedPlanner:
    def __init__(self, plans: dict[str, PlanGraph]) -> None:
        self.plans = dict(plans)

    def request(self, snapshot: Wire) -> Future[PlanGraph]:
        ticket: Future[PlanGraph] = Future()
        ticket.set_result(self.plans[snapshot["intent"]["plan"]])
        return ticket


class ThreadPlanner:
    def __init__(self, pool: WorkerPool, plan: Callable[[Wire], PlanGraph]) -> None:
        self.pool, self.plan = pool, plan

    def request(self, snapshot: Wire) -> Future[PlanGraph]:
        return self.pool.submit(self.plan, snapshot)
