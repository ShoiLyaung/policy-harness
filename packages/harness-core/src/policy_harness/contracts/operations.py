"""Compile the core-execution binding and decode evidence at the transport boundary."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Generic, Literal, TypeVar, cast

from ..canonical import jcs_bytes
from ..s1.port import RawReply
from .errors import ContractConfigError, LocalContractError
from .registry import ContractRegistry, Validator

Operation = Literal[
    "getHealth",
    "listCapabilities",
    "createExecution",
    "lookupInvocation",
    "getExecution",
    "cancelExecution",
]
Failure = Literal["io", "non_2xx", "media", "json", "schema", "correlation"]
T_co = TypeVar("T_co", covariant=True)
_TOKEN = object()


@dataclass(frozen=True)
class Advice:
    suppress_resend: bool = False
    alert: bool = False


class ErrorPolicy:
    def __init__(
        self, rules: Mapping[tuple[Operation, int | None], Advice] | None = None
    ) -> None:
        self._rules = dict(rules or {})

    def classify(self, op: Operation, status: int | None) -> Advice:
        return self._rules.get((op, status), Advice())


@dataclass(frozen=True)
class UncertainTransport:
    op: Operation
    status: int | None
    reason: Failure
    problem: Mapping[str, object] | None
    advice: Advice


@dataclass(frozen=True, init=False)
class Valid(Generic[T_co]):
    raw: bytes
    op: Operation

    def __init__(self, token: object, raw: bytes, op: Operation) -> None:
        if token is not _TOKEN:
            raise TypeError("validated replies must come from the operation decoder")
        object.__setattr__(self, "raw", raw)
        object.__setattr__(self, "op", op)

    @property
    def value(self) -> T_co:
        # Return an independent wire view so mutation cannot invalidate this witness.
        return cast(T_co, json.loads(self.raw))


@dataclass(frozen=True)
class Correlation:
    invocation_id: str | None = None
    execution_id: str | None = None
    body_id: str | None = None
    profile_revision: str | None = None


NO_BINDING = Correlation()


@dataclass(frozen=True)
class PreparedRequest:
    op: Operation
    method: str
    path_template: str
    path: Mapping[str, str]
    query: Mapping[str, str | tuple[str, ...]]
    headers: Mapping[str, str]
    body: bytes | None
    expected: Correlation


@dataclass(frozen=True)
class Parameter:
    location: str
    name: str
    required: bool
    validator: Validator


@dataclass(frozen=True)
class OperationSpec:
    method: str
    path: str
    parameters: tuple[Parameter, ...]
    request: Validator | None
    response: Validator
    problem: Validator


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON member")
    return result


def _finite(number: str) -> float:
    value = float(number)
    if not math.isfinite(value):
        raise ValueError("non-finite JSON number")
    return value


def _parse(raw: bytes) -> Any:
    return json.loads(
        raw.decode("utf-8"),
        parse_constant=_finite,
        parse_float=_finite,
        object_pairs_hook=_json_object,
    )


def _matches(op: Operation, req: PreparedRequest, value: Any) -> bool:
    if op in ("getHealth", "listCapabilities"):
        return True
    expected = req.expected
    if (
        expected.invocation_id is not None
        and value["invocation_id"] != expected.invocation_id
    ):
        return False
    if (
        "execution_id" in value
        and expected.execution_id is not None
        and value["execution_id"] != expected.execution_id
    ):
        return False
    body = value.get("body_ref")
    evidence_body = value.get("core_evidence", {}).get("body_ref")
    for ref in (body, evidence_body):
        if ref is not None and (
            (expected.body_id is not None and ref["body_id"] != expected.body_id)
            or (
                expected.profile_revision is not None
                and ref["profile_revision"] != expected.profile_revision
            )
        ):
            return False
    if body is not None and evidence_body is not None and body != evidence_body:
        return False
    result = value.get("result")
    return result is None or (
        result["execution_id"] == value["execution_id"] and result["body_ref"] == body
    )


class Operations:
    def __init__(self, registry: ContractRegistry) -> None:
        doc = registry.openapi

        def local(entry: dict[str, Any]) -> dict[str, Any]:
            if "$ref" not in entry:
                return entry
            ref = entry["$ref"]
            if not ref.startswith("#/"):
                raise ContractConfigError(
                    f"unexpected OpenAPI component reference: {ref}"
                )
            target: dict[str, Any] = doc
            for key in ref[2:].split("/"):
                target = target[key]
            return target

        def content(
            entry: dict[str, Any], media: str = "application/json"
        ) -> Validator:
            return registry.compile(local(entry)["content"][media]["schema"])

        self.specs: dict[Operation, OperationSpec] = {}
        for path, item in doc["paths"].items():
            for method, operation in item.items():
                if method == "parameters":
                    continue
                parameters = []
                for raw in item.get("parameters", []) + operation.get("parameters", []):
                    p = local(raw)
                    parameters.append(
                        Parameter(
                            p["in"],
                            p["name"],
                            p.get("required", False),
                            registry.compile(p["schema"]),
                        )
                    )
                responses = operation["responses"]
                self.specs[operation["operationId"]] = OperationSpec(
                    method.upper(),
                    path,
                    tuple(parameters),
                    content(operation["requestBody"])
                    if "requestBody" in operation
                    else None,
                    content(responses["2XX"]),
                    content(responses["default"], "application/problem+json"),
                )

    def prepare(
        self,
        op: Operation,
        *,
        path: Mapping[str, str] | None = None,
        query: Mapping[str, str | list[str]] | None = None,
        headers: Mapping[str, str] | None = None,
        body: Any = None,
        expected: Correlation = NO_BINDING,
    ) -> PreparedRequest:
        spec = self.specs[op]
        paths = dict(path or {})
        queries = dict(query or {})
        normalized = {k.lower(): v for k, v in (headers or {}).items()}
        if len(normalized) != len(headers or {}):
            raise LocalContractError("duplicate header")
        groups: dict[str, Mapping[str, object]] = {
            "path": paths,
            "query": queries,
            "header": normalized,
        }
        for p in spec.parameters:
            name = p.name.lower() if p.location == "header" else p.name
            group = groups[p.location]
            if name in group:
                p.validator.validate(group[name])
            elif p.required:
                raise LocalContractError(f"missing {p.location} parameter: {p.name}")
        for location in ("path", "query"):
            if groups[location].keys() - {
                p.name for p in spec.parameters if p.location == location
            }:
                raise LocalContractError(f"unexpected {location} parameter")

        payload = None
        if spec.request is not None:
            if isinstance(body, bytes):
                payload = body
                try:
                    body = _parse(payload)
                except (ValueError, RecursionError) as exc:
                    raise LocalContractError("invalid frozen request") from exc
            canonical = jcs_bytes(body)
            spec.request.validate(body)
            if payload is None:
                payload = canonical
            if (
                "idempotency-key" in normalized
                and normalized["idempotency-key"] != body["idempotency_key"]
            ):
                raise LocalContractError("idempotency key mismatch")
            if op == "cancelExecution" and paths["id"] != body["execution_id"]:
                raise LocalContractError("execution ID mismatch")
        elif body is not None:
            raise LocalContractError("unexpected request body")

        invocation = (
            body["invocation_id"]
            if op == "createExecution"
            else paths.get("invocation_id")
        )
        execution = paths.get("id")
        query_body = queries.get("body_id")
        body_id = body["body_ref"]["body_id"] if op == "createExecution" else query_body
        revision = (
            body["body_ref"]["profile_revision"] if op == "createExecution" else None
        )
        for actual, known in (
            (invocation, expected.invocation_id),
            (execution, expected.execution_id),
            (body_id, expected.body_id),
            (revision, expected.profile_revision),
        ):
            if actual is not None and known is not None and actual != known:
                raise LocalContractError("request conflicts with known binding")
        binding = Correlation(
            invocation or expected.invocation_id,
            execution or expected.execution_id,
            body_id if isinstance(body_id, str) else expected.body_id,
            revision or expected.profile_revision,
        )
        return PreparedRequest(
            op,
            spec.method,
            spec.path,
            MappingProxyType(paths),
            MappingProxyType(
                {k: tuple(v) if isinstance(v, list) else v for k, v in queries.items()}
            ),
            MappingProxyType(normalized),
            payload,
            binding,
        )

    def decode(
        self, request: PreparedRequest, raw: RawReply, policy: ErrorPolicy
    ) -> Valid[Any] | UncertainTransport:
        op = request.op
        spec = self.specs[op]
        media = raw.media_type.partition(";")[0].strip().lower()
        if not 200 <= raw.status < 300:
            problem = None
            if media == "application/problem+json":
                try:
                    diagnostic = _parse(raw.body)
                    spec.problem.validate(diagnostic)
                    problem = diagnostic
                except (ValueError, RecursionError):
                    pass
            return UncertainTransport(
                op, raw.status, "non_2xx", problem, policy.classify(op, raw.status)
            )
        reason: Failure
        if media != "application/json":
            reason = "media"
        else:
            try:
                value = _parse(raw.body)
                spec.response.validate(value)
            except LocalContractError:
                reason = "schema"
            except (ValueError, RecursionError):
                reason = "json"
            else:
                if _matches(op, request, value):
                    return Valid(_TOKEN, raw.body, op)
                reason = "correlation"
        return UncertainTransport(
            op, raw.status, reason, None, policy.classify(op, raw.status)
        )
