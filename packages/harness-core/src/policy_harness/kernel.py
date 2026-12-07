from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from sqlite3 import Row
from time import time_ns
from typing import TYPE_CHECKING, Any, Generic, Literal, Protocol, TypeVar, cast

from .contracts.operations import UncertainTransport, Valid
from .model import Document, GapReport
from .ports import (
    AttemptDispatch,
    BoundCall,
    Candidate,
    DispatchGuard,
    E,
    Permit,
    Ports,
    Q,
    Query,
    R,
    ReadView,
    Sending,
    ToolBinding,
)
from .runtime import Key, Settings, Slots
from .s1.client import AdmissionRecord, CoreExecutionClient

if TYPE_CHECKING:
    from .store.sqlite import Store, Tx

Phase = Literal["ingress", "pre", "normal", "idle"]
Stage = Literal[
    "admit", "freeze", "eligible", "before_send", "allow_send", "after_send"
]
Scope = Literal["connection", "driver_start"]


@dataclass
class Turn:
    tags: set[str] = field(default_factory=set)
    ingress_yields: bool = False

    def has(self, tag: str) -> bool:
        return tag in self.tags


@dataclass(frozen=True)
class LaneSpec:
    key: str
    phase: Phase
    priority: int
    run: Callable[[Turn], bool]


class SchedulePolicy(Protocol):
    def after_ingress(self, turn: Turn) -> None: ...
    def rotate(self, turn: Turn) -> bool: ...


def lane(
    key: str, priority: int, run: Callable[[], bool], phase: Phase = "normal"
) -> LaneSpec:
    return LaneSpec(key, phase, priority, lambda _: run())


class Kernel:
    def __init__(
        self, lanes: Sequence[LaneSpec], policies: Sequence[SchedulePolicy]
    ) -> None:
        ordered = sorted(lanes, key=lambda entry: (entry.priority, entry.key))
        self.slots = {entry.key: entry.run for entry in ordered}
        if len(self.slots) != len(ordered):
            raise ValueError("duplicate lane key")
        self.phases = {
            phase: tuple(entry.key for entry in ordered if entry.phase == phase)
            for phase in ("ingress", "pre", "normal", "idle")
        }
        self.policies = tuple(policies)
        self.cursor = 0

    def run(self, key: str) -> bool:
        return self.slots[key](Turn())

    def step(self) -> bool:
        turn = Turn()
        ingested = exclusive = False
        for key in self.phases["ingress"]:
            turn.ingress_yields = False
            if self.slots[key](turn):
                ingested = True
                if not turn.ingress_yields:
                    exclusive = True
                    break
        for policy in self.policies:
            policy.after_ingress(turn)
        if any(self.slots[key](turn) for key in self.phases["pre"]):
            return True
        if exclusive:
            return True
        rotating = any(policy.rotate(turn) for policy in self.policies)
        normal = self.phases["normal"]
        start = self.cursor if rotating else 0
        for offset in range(len(normal)):
            index = (start + offset) % len(normal)
            if self.slots[normal[index]](turn):
                if rotating:
                    self.cursor = (index + 1) % len(normal)
                return True
        return any(self.slots[key](turn) for key in self.phases["idle"]) or ingested


class Guard:
    def admit(self, tx: Tx, c: Candidate, b: BoundCall) -> bool:
        return True

    def freeze(self, tx: Tx, c: Candidate, b: BoundCall, inv: Document) -> None:
        pass

    def eligible(self, db: ReadView, a: Row) -> bool:
        return True

    def before_send(self, s: Sending) -> Permit:
        return Permit(True)

    def allow_send(
        self, tx: Tx, s: Sending, b: BoundCall | GapReport, permit: Permit
    ) -> bool:
        return True

    def after_send(
        self, tx: Tx, s: Sending, reply: Valid[AdmissionRecord] | UncertainTransport
    ) -> None:
        pass


@dataclass(frozen=True)
class GuardSpec:
    stage: Stage
    priority: int
    name: str
    guard: DispatchGuard
    provides: str | None = None


@dataclass(frozen=True)
class SchemaFragment:
    key: str
    requires: tuple[str, ...]
    statements: tuple[str, ...]


@dataclass(frozen=True)
class Migration:
    key: str
    requires: tuple[str, ...]
    needed: Callable[[ReadView], bool]
    apply: Callable[[Tx], None]


@dataclass(frozen=True)
class OpenHook:
    scope: Scope
    priority: int
    run: Callable[[Tx], None]
    group: str | None = None


@dataclass(frozen=True)
class QueryBinding(Generic[Q, R]):
    query: Query[Q, R]
    handler: Callable[[ReadView, Q], R]


@dataclass(frozen=True)
class Subscription(Generic[E]):
    event: type[E]
    priority: int
    handler: Callable[[Tx, E], None]


ChangeCheck = Callable[[Row, Document], bool]
Settlement = Callable[[str, int], bool]
ProgressPolicy = Key[Callable[["Tx", Row, str], None]]("progress_policy")


class ReplanService(Protocol):
    def __call__(
        self,
        tx: Tx,
        task: str,
        revision: int,
        cause: Document,
        intent: Document | None = None,
    ) -> bool: ...


Replan = Key[ReplanService]("replan")
CancelSettlement = Key[Callable[[], bool]]("cancel_settlement")
Binding = Key[ToolBinding]("binding")
Inspect = Key[ChangeCheck]("inspect")
Settled = Key[Settlement]("settled")
HistoryMatches = Key[Callable[[Document], bool]]("history_matches")


def noop(point: str) -> None:
    pass


@dataclass
class Faults:
    cut: Callable[[str], None] = noop


class Services:
    dispatch: AttemptDispatch

    def __init__(
        self,
        store: Store,
        ports: Ports,
        client: CoreExecutionClient,
        config: Settings,
        bindings: Slots | None,
    ) -> None:
        self.store, self.ports, self.client, self.config = store, ports, client, config
        self.clock = ports.clock
        self.faults = Faults()
        self.bindings = Slots(bindings)

    def cut(self, point: str) -> None:
        self.faults.cut(point)


class Registrar:
    def __init__(self) -> None:
        self.lanes: list[LaneSpec] = []
        self.guards: list[GuardSpec] = []
        self.policies: list[SchedulePolicy] = []
        self.on_open: list[OpenHook] = []
        self.startup: list[Callable[[], object]] = []
        self.verification_committed: list[Callable[[Row, str], None]] = []
        self.providers: dict[str, list[QueryBinding[Any, Any]]] = {}
        self.subscriptions: list[Subscription[Any]] = []

    def query(self, query: Query[Q, R], handler: Callable[[ReadView, Q], R]) -> None:
        group = self.providers.setdefault(query.key, [])
        if group and (query is not group[0].query or query.combine is None):
            raise ValueError(f"duplicate query {query.key}")
        group.append(QueryBinding(query, handler))

    def subscribe(
        self, event: type[E], priority: int, handler: Callable[[Tx, E], None]
    ) -> None:
        self.subscriptions.append(Subscription(event, priority, handler))
        self.subscriptions.sort(key=lambda s: s.priority)


@dataclass(frozen=True)
class HarnessModule:
    name: str
    priority: int
    schema: tuple[SchemaFragment, ...]
    migrations: tuple[Migration, ...] = ()
    bind_connection: Callable[[Registrar], None] | None = None
    bind: Callable[[Services, Registrar], None] | None = None


Node = TypeVar("Node", SchemaFragment, Migration)


def ordered(nodes: Sequence[Node], available: set[str]) -> tuple[Node, ...]:
    pending = {node.key: node for node in nodes}
    if len(pending) != len(nodes) or available.intersection(pending):
        raise ValueError("duplicate schema or migration key")
    result: list[Node] = []
    while pending:
        key = next(
            (k for k in sorted(pending) if available.issuperset(pending[k].requires)),
            None,
        )
        if key is None:
            raise ValueError(
                f"missing or cyclic schema dependencies: {sorted(pending)}"
            )
        result.append(pending.pop(key))
        available.add(key)
    return tuple(result)


class Assembly:
    def __init__(self, modules: Sequence[HarnessModule], core: HarnessModule) -> None:
        self.now: Callable[[], int] = time_ns
        self.modules = tuple(sorted(modules, key=lambda m: (m.priority, m.name)))
        if len({m.name for m in modules}) != len(modules):
            raise ValueError("duplicate harness module")
        parts = (*self.modules, core)
        available: set[str] = set()
        self.schema = ordered([f for m in parts for f in m.schema], available)
        self.migrations = ordered([f for m in parts for f in m.migrations], available)
        self.registrar = Registrar()
        for part in parts:
            if part.bind_connection is not None:
                part.bind_connection(self.registrar)

    def check_tables(self, view: ReadView) -> None:
        known = {
            name.lower()
            for fragment in self.schema
            for statement in fragment.statements
            for name in re.findall(
                r"^CREATE TABLE (?:IF NOT EXISTS )?(\w+)", statement, re.IGNORECASE
            )
        }
        unknown = {
            r[0].lower()
            for r in view.rows("SELECT name FROM sqlite_master WHERE type='table'")
            if not r[0].startswith("sqlite_")
        } - known
        if unknown:
            raise ValueError(f"unowned tables in active harness: {sorted(unknown)}")

    def ask(self, view: ReadView, query: Query[Q, R], arg: Q) -> R:
        group = self.registrar.providers.get(query.key)
        if not group:
            return query.default(view, arg)
        if group[0].query is not query:
            raise ValueError(f"query type mismatch: {query.key}")
        if query.combine is None:
            return cast(R, group[0].handler(view, arg))
        return query.combine([b.handler(view, arg) for b in group])

    def emit(self, tx: Tx, event: E) -> None:
        kind = type(event)
        if kind in tx.emitting:
            raise ValueError(f"recursive event: {kind.__name__}")
        tx.emitting.add(kind)
        try:
            for sub in self.registrar.subscriptions:
                if sub.event is kind:
                    sub.handler(tx, event)
        finally:
            tx.emitting.remove(kind)

    def hooks(self, scope: Scope) -> list[OpenHook]:
        return sorted(
            (h for h in self.registrar.on_open if h.scope == scope),
            key=lambda h: h.priority,
        )

    def start_groups(self) -> list[list[OpenHook]]:
        groups: dict[str | int, list[OpenHook]] = {}
        for index, hook in enumerate(self.hooks("driver_start")):
            key = index if hook.group is None else hook.group
            groups.setdefault(key, []).append(hook)
        return list(groups.values())
