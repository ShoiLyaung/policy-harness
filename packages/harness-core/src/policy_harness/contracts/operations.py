"""Compile the core-execution binding and prepare validated requests."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Any, Literal

from ..canonical import jcs_bytes, plain_json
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
    try:
        if Decimal(number) != Decimal(repr(value)):
            raise ValueError("JSON number loses precision in binary64")
    except InvalidOperation as exc:
        raise ValueError("invalid decimal token") from exc
    return value


def _parse(raw: bytes) -> Any:
    return json.loads(
        raw.decode("utf-8"),
        parse_constant=_finite,
        parse_float=_finite,
        object_pairs_hook=_json_object,
    )


class Operations:
    def __init__(self, registry: ContractRegistry) -> None:
        try:
            self.specs = self._compile_specs(registry)
        except (KeyError, TypeError, AttributeError) as exc:
            raise ContractConfigError(f"malformed OpenAPI operation: {exc}") from exc

    @staticmethod
    def _compile_specs(registry: ContractRegistry) -> dict[Operation, OperationSpec]:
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

        specs: dict[Operation, OperationSpec] = {}
        for path, item in doc["paths"].items():
            for method, operation in item.items():
                if method not in {
                    "get",
                    "put",
                    "post",
                    "delete",
                    "options",
                    "head",
                    "patch",
                    "trace",
                }:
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
                specs[operation["operationId"]] = OperationSpec(
                    method.upper(),
                    path,
                    tuple(parameters),
                    content(operation["requestBody"])
                    if "requestBody" in operation
                    else None,
                    content(responses["2XX"]),
                    content(responses["default"], "application/problem+json"),
                )

        return specs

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
            try:
                if isinstance(body, (bytes, bytearray, memoryview)):
                    payload = bytes(body)
                    body = _parse(payload)
                else:
                    body = plain_json(body)
                canonical = jcs_bytes(body)
                spec.request.validate(body)
            except LocalContractError:
                raise
            except (ValueError, RecursionError) as exc:
                raise LocalContractError("invalid request body") from exc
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
