from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, cast

from .ports import E, Q, Query, R, ReadView

if TYPE_CHECKING:
    from .store.sqlite import Tx

Scope = Literal["connection", "driver_start"]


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


class Registrar:
    def __init__(self) -> None:
        self.on_open: list[OpenHook] = []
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
