"""In-process client for the six core-execution operations."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Literal, TypedDict

from ..contracts.errors import LocalContractError
from ..contracts.operations import (
    NO_BINDING,
    Advice,
    Correlation,
    ErrorPolicy,
    Operations,
    PreparedRequest,
    UncertainTransport,
    Valid,
    safe_advice,
)
from .port import S1Transport, TransportIOError

__all__ = [
    "AdmissionRecord",
    "Advice",
    "CoreExecutionClient",
    "ErrorPolicy",
    "Execution",
    "InvocationLookup",
]


class _LedgerFields(TypedDict, total=False):
    idempotency_key: str
    reason_code: str
    execution_id: str


class AdmissionRecord(_LedgerFields):
    protocol_version: str
    invocation_id: str
    status: Literal["PENDING", "REJECTED", "ADMITTED"]


class InvocationLookup(_LedgerFields):
    protocol_version: str
    invocation_id: str
    status: Literal["PENDING", "REJECTED", "ADMITTED", "ABSENT"]
    checked_at: dict[str, object]
    ledger_covered_from: dict[str, object]
    core_evidence: dict[str, object]


class _ExecutionFields(TypedDict, total=False):
    started_at: dict[str, Any]
    terminal_at: dict[str, Any]
    progress: dict[str, Any]
    result: dict[str, Any]


class Execution(_ExecutionFields):
    protocol_version: str
    execution_id: str
    invocation_id: str
    body_ref: dict[str, str]
    core_evidence: dict[str, Any]
    state: Literal["ADMITTED", "RUNNING", "STOPPING", "SUCCEEDED", "FAILED", "CANCELED"]
    revision: int
    admitted_at: dict[str, Any]
    updated_at: dict[str, Any]
    leases: list[dict[str, Any]]
    cancel: dict[str, Any]


class CoreExecutionClient:
    """Use the same durable mutation guard for a client's retries and restarts."""

    def __init__(
        self,
        operations: Operations,
        transport: S1Transport,
        policy: ErrorPolicy | None = None,
        *,
        freeze_mutation: Callable[[PreparedRequest], PreparedRequest],
    ) -> None:
        self.operations = operations
        self.transport = transport
        self.policy = ErrorPolicy() if policy is None else policy
        self.freeze_mutation = freeze_mutation

    def _exchange(self, request: PreparedRequest) -> Valid[Any] | UncertainTransport:
        try:
            raw = self.transport.exchange(request)
        except TransportIOError:
            return UncertainTransport(
                request.op, None, "io", None, safe_advice(self.policy, request.op, None)
            )
        return self.operations.decode(request, raw, self.policy)

    def health(self) -> Valid[dict[str, object]] | UncertainTransport:
        return self._exchange(self.operations.prepare("getHealth"))

    def capabilities(self) -> Valid[list[dict[str, object]]] | UncertainTransport:
        return self._exchange(self.operations.prepare("listCapabilities"))

    def create(
        self,
        frozen: bytes | bytearray | memoryview | Mapping[str, object],
        *,
        key: str | None = None,
        expected: Correlation = NO_BINDING,
    ) -> Valid[AdmissionRecord] | UncertainTransport:
        return self.prepare_create(frozen, key=key, expected=expected)()

    def prepare_create(
        self,
        frozen: bytes | bytearray | memoryview | Mapping[str, object],
        *,
        key: str | None = None,
        expected: Correlation = NO_BINDING,
    ) -> Callable[[], Valid[AdmissionRecord] | UncertainTransport]:
        """Validate and durably bind the exact request before timing its transport handoff."""
        headers = {} if key is None else {"Idempotency-Key": key}
        request = self.operations.prepare(
            "createExecution", headers=headers, body=frozen, expected=expected
        )
        prepared = self.freeze_mutation(request)
        return lambda: self._exchange(prepared)

    def lookup(
        self,
        invocation_id: str,
        *,
        body_id: str | None = None,
        resource_ids: list[str] | tuple[str, ...] = (),
        expected: Correlation = NO_BINDING,
    ) -> Valid[InvocationLookup] | UncertainTransport:
        query: dict[str, str | list[str]] = {}
        if body_id is not None:
            query["body_id"] = body_id
        if not isinstance(resource_ids, (list, tuple)):
            raise LocalContractError("resource_ids must be a list or tuple")
        if resource_ids:
            query["resource_ids"] = list(resource_ids)
        return self._exchange(
            self.operations.prepare(
                "lookupInvocation",
                path={"invocation_id": invocation_id},
                query=query,
                expected=expected,
            )
        )

    def execution(
        self,
        execution_id: str,
        *,
        expected: Correlation = NO_BINDING,
    ) -> Valid[Execution] | UncertainTransport:
        return self._exchange(
            self.operations.prepare(
                "getExecution", path={"id": execution_id}, expected=expected
            )
        )

    def cancel(
        self,
        execution_id: str,
        frozen: bytes | bytearray | memoryview | Mapping[str, object],
        *,
        key: str,
        expected: Correlation = NO_BINDING,
    ) -> Valid[Execution] | UncertainTransport:
        headers = {"Idempotency-Key": key}
        request = self.operations.prepare(
            "cancelExecution",
            path={"id": execution_id},
            headers=headers,
            body=frozen,
            expected=expected,
        )
        return self._exchange(self.freeze_mutation(request))
