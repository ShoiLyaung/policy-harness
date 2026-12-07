from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from sqlite3 import Row
from typing import TYPE_CHECKING, Any, Generic, Protocol, TypeVar, runtime_checkable

from .context import World
from .contracts.operations import UncertainTransport, Valid
from .contracts.registry import ContractRegistry
from .model import Document, GapReport
from .plan import Planner, PlanNode
from .runtime import Clock, Stamp
from .s1.client import AdmissionRecord
from .s1.port import S1Transport

if TYPE_CHECKING:
    from .store.sqlite import Tx


class S0AuthorityReader(Protocol):
    def history(self, record_ref: str) -> Document | None: ...
    def body_evidence(self, body_id: str) -> Document | None: ...


@dataclass(frozen=True)
class Ports:
    planner: Planner
    world: World
    authority: S0AuthorityReader
    transport: S1Transport
    clock: Clock
    contracts: ContractRegistry


# monitoring provides this guard for clause-bearing static and resolver bindings.
ClauseDelivery = "monitor"


@dataclass(frozen=True)
class BoundCall:
    card: Document
    invocation: Document
    clauses: tuple[Document, ...]
    peers: frozenset[str]
    closure: Document

    @property
    def required_guards(self) -> tuple[str, ...]:
        return (ClauseDelivery,) if self.clauses else ()


class ToolBinding(Protocol):
    def resolve(
        self, task: Row, node: PlanNode, *, exclude_inv: str = ""
    ) -> BoundCall | GapReport: ...


@runtime_checkable
class CapabilityCatalog(Protocol):
    def candidates(self, body: str) -> tuple[Document, ...]: ...


@dataclass(frozen=True)
class Candidate:
    task: Row
    node: PlanNode
    source: str | None = None


@dataclass(frozen=True)
class Sending:
    attempt: Row
    invocation: Document
    after_handoff: bool


@dataclass(frozen=True)
class Permit:
    allowed: bool
    until: Stamp | None = None


class ReadView(Protocol):
    def ask(self, query: Query[Q, R], arg: Q) -> R: ...
    def one(self, sql: str, args: Sequence[Any] = ()) -> Row | None: ...
    def rows(self, sql: str, args: Sequence[Any] = ()) -> list[Row]: ...


class DispatchGuard(Protocol):
    def admit(self, tx: Tx, c: Candidate, b: BoundCall) -> bool: ...
    def freeze(self, tx: Tx, c: Candidate, b: BoundCall, inv: Document) -> None: ...
    def eligible(self, db: ReadView, a: Row) -> bool: ...
    def before_send(self, s: Sending) -> Permit: ...
    def allow_send(
        self, tx: Tx, s: Sending, b: BoundCall | GapReport, permit: Permit
    ) -> bool: ...
    def after_send(
        self, tx: Tx, s: Sending, reply: Valid[AdmissionRecord] | UncertainTransport
    ) -> None: ...


@dataclass(frozen=True)
class AttemptPlan:
    bound: BoundCall
    before_freeze: Callable[[Tx], None] | None = None
    after_freeze: Callable[[Tx, Document], bool] | None = None


class AttemptDispatch(Protocol):
    def resolve(
        self, task: Row, node: PlanNode, *, exclude_inv: str = ""
    ) -> BoundCall | GapReport: ...
    def prepare_attempt(
        self, candidate: Candidate, review: Callable[[Tx], AttemptPlan | bool]
    ) -> bool: ...


Q = TypeVar("Q")
R = TypeVar("R")
E = TypeVar("E")


@dataclass(frozen=True)
class Query(Generic[Q, R]):
    key: str
    default: Callable[[ReadView, Q], R]
    combine: Callable[[Sequence[R]], R] | None = None


CandidateCapabilities = Query[str, tuple[Document, ...]](
    "candidate_capabilities", lambda db, body: ()
)


@dataclass(frozen=True)
class ConfirmedIntent:
    task: str
    principal: str
    previous: int
    observation: str
    intent: Document


@dataclass(frozen=True)
class TaskReplanned:
    task: str
    from_rev: int
    to_rev: int
    cause: Document


# interrupts → store and core evidence
WholeBodyFence = Query[str, bool]("whole_body_fence", lambda db, body: False, any)
# interrupts → driver, executor and monitoring
NodeBlocked = Query[tuple[str, int, str], bool]("node_blocked", lambda db, k: False)
# interrupts → driver, executor and monitoring
ReviewHold = Query[Candidate, bool]("review_hold", lambda db, c: False)
# monitoring → interrupts and monitoring
PhaseByInvocation = Query[str, Row | None]("phase_by_invocation", lambda db, inv: None)
# monitoring phase lookup
PhaseById = Query[str, Row | None]("phase_by_id", lambda db, uid: None)
# monitoring → interrupts
HadNonControlDelivery = Query[str, bool](
    "had_non_control_delivery", lambda db, inv: False
)
# monitoring → interrupts and reconcile
PhaseClosed = Query[str, bool]("phase_closed", lambda db, inv: True)
# monitoring → interrupts
FailureRecorded = Query[tuple[str, str, str], bool](
    "failure_recorded", lambda db, k: False
)
# interrupts → monitoring
ProcessedObservation = Query[tuple[str, str], Row | None](
    "processed_observation", lambda db, k: None
)
# interrupts → monitoring
AppliedProtection = Query[tuple[str, str, str, str], bool](
    "applied_protection", lambda db, k: False
)
# optional mutation journals → store
FrozenMutation = Query[str, list[Row]](
    "frozen_mutation",
    lambda db, k: [],
    lambda groups: [r for group in groups for r in group],
)
# reconcile (core fallback) → executor
PendingScope = Query[tuple[str, str], list[Row]](
    "pending_scope",
    lambda db, k: db.rows(
        "SELECT a.eid,o.payload FROM attempts a JOIN tasks t USING(task) JOIN outbox o USING(inv) "
        "WHERE t.body=? AND a.inv!=? AND a.state IN ('RECONCILING','CREATE_POSSIBLY_SENT')",
        k,
    ),
)
# recovery → executor
ExecutionScope = Query[tuple[str, str], list[Row]]("execution_scope", lambda db, k: [])


@dataclass(frozen=True)
class LegacyFence:
    body: str
    rid: str
    cause: str


FenceRow = tuple[str, str, str, str, str | None, bytes | None]
FenceMatch = tuple[bool, tuple[FenceRow, ...]]
# interrupts and recovery → store migration
ClassifyFence = Query[LegacyFence, FenceMatch](
    "classify_fence",
    lambda db, f: (False, ()),
    lambda matches: (
        any(m[0] for m in matches),
        tuple(r for _, rows in matches for r in rows),
    ),
)


# core API → reconcile and interrupts
@dataclass(frozen=True)
class CancelRegistered:
    task: str
    rev: int
    request: str


# store → briefs
@dataclass(frozen=True)
class OutboxFenceExamined:
    task: str
    inv: str
    changed: bool


# recovery → resolver
@dataclass(frozen=True)
class ResourceAccounted:
    body: str
    profile: str
    rid: str
    controller: int
    generation: int
    token: str | None
    record: str


# interrupts → monitoring
@dataclass(frozen=True)
class InterruptFenced:
    task: str
    rev: int
    body: str
    event: Document


# store → reconcile
@dataclass(frozen=True)
class TerminalLedgerObserved:
    attempt: Row
    state: str
    cancel: str


# driver → resolver
@dataclass(frozen=True)
class LiveRead:
    attempt: Row
    invocation: Document
    execution: Document
    qualified: bool
    clock: Clock
    age_ms: int
