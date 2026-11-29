"""In-process client for the six core-execution operations."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, TypedDict

from ..contracts.operations import (
    NO_BINDING,
    Advice,
    Correlation,
    ErrorPolicy,
    Operations,
    PreparedRequest,
    UncertainTransport,
    Valid,
)
from .port import S1Transport

__all__ = ["Advice", "CoreExecutionClient", "ErrorPolicy"]


class _LedgerFields(TypedDict, total=False):
    reason_code: str
    execution_id: str


class AdmissionRecord(_LedgerFields):
    invocation_id: str
    status: Literal["PENDING", "REJECTED", "ADMITTED"]


class InvocationLookup(_LedgerFields):
    invocation_id: str
    status: Literal["PENDING", "REJECTED", "ADMITTED", "ABSENT"]
    checked_at: dict[str, object]
    ledger_covered_from: dict[str, object]
    core_evidence: dict[str, object]


class Execution(TypedDict):
    execution_id: str
    invocation_id: str
    state: str
    body_ref: dict[str, str]
    cancel: dict[str, object]
    core_evidence: dict[str, object]


class CoreExecutionClient:
    def __init__(
        self,
        operations: Operations,
        transport: S1Transport,
        policy: ErrorPolicy | None = None,
    ) -> None:
        self.operations = operations
        self.transport = transport
        self.policy = policy or ErrorPolicy()

    def _exchange(self, request: PreparedRequest) -> Valid[Any] | UncertainTransport:
        try:
            raw = self.transport.exchange(request)
        except OSError:
            return UncertainTransport(
                request.op, None, "io", None, self.policy.classify(request.op, None)
            )
        return self.operations.decode(request, raw, self.policy)

    def health(self) -> Valid[dict[str, object]] | UncertainTransport:
        return self._exchange(self.operations.prepare("getHealth"))

    def capabilities(self) -> Valid[list[dict[str, object]]] | UncertainTransport:
        return self._exchange(self.operations.prepare("listCapabilities"))

    def create(
        self,
        frozen: bytes | Mapping[str, object],
        *,
        key: str | None = None,
        expected: Correlation = NO_BINDING,
    ) -> Valid[AdmissionRecord] | UncertainTransport:
        headers = {} if key is None else {"Idempotency-Key": key}
        return self._exchange(
            self.operations.prepare(
                "createExecution", headers=headers, body=frozen, expected=expected
            )
        )

    def lookup(
        self,
        invocation_id: str,
        *,
        body_id: str | None = None,
        resource_ids: tuple[str, ...] = (),
        expected: Correlation = NO_BINDING,
    ) -> Valid[InvocationLookup] | UncertainTransport:
        query: dict[str, str | list[str]] = {}
        if body_id is not None:
            query["body_id"] = body_id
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
        frozen: bytes | Mapping[str, object],
        *,
        key: str | None,
        expected: Correlation = NO_BINDING,
    ) -> Valid[Execution] | UncertainTransport:
        headers = {} if key is None else {"Idempotency-Key": key}
        return self._exchange(
            self.operations.prepare(
                "cancelExecution",
                path={"id": execution_id},
                headers=headers,
                body=frozen,
                expected=expected,
            )
        )
