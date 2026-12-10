"""Compile the core-execution binding and decode evidence at the transport boundary."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Any, Generic, Literal, TypeVar, cast, get_args

from ..canonical import jcs_bytes, plain_json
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


def _valid_advice(value: object) -> bool:
    return (
        type(value) is Advice
        and type(value.suppress_resend) is bool
        and type(value.alert) is bool
    )


def _prohibits_resend(status: int | None) -> bool:
    return status is not None and status != 429 and not 500 <= status < 600


class ErrorPolicy:
    def __init__(
        self, rules: Mapping[tuple[Operation, int | None], Advice] | None = None
    ) -> None:
        if rules is not None and not isinstance(rules, Mapping):
            raise TypeError("policy rules must be a mapping")
        self._rules = dict(rules or {})
        for key, advice in self._rules.items():
            if not (
                isinstance(key, tuple)
                and len(key) == 2
                and key[0] in get_args(Operation)
                and (
                    key[1] is None
                    or (isinstance(key[1], int) and not isinstance(key[1], bool))
                )
                and _valid_advice(advice)
            ):
                raise TypeError("expected (operation, status) mapped to boolean Advice")

    def classify(self, op: Operation, status: int | None) -> Advice:
        configured = self._rules.get((op, status), Advice())
        return Advice(
            _prohibits_resend(status) or configured.suppress_resend, configured.alert
        )


def safe_advice(policy: ErrorPolicy, op: Operation, status: int | None) -> Advice:
    prohibited = _prohibits_resend(status)
    try:
        advice = policy.classify(op, status)
        if _valid_advice(advice):
            return Advice(prohibited or advice.suppress_resend, advice.alert)
    except Exception:  # noqa: BLE001 -- classifier failures cannot replace the transport outcome.
        return Advice(suppress_resend=prohibited, alert=True)
    return Advice(suppress_resend=prohibited, alert=True)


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
        """Return a fresh parse per access. Bind once to reuse the decoded value."""
        return cast(T_co, json.loads(self.raw))


@dataclass(frozen=True)
class Correlation:
    invocation_id: str | None = None
    execution_id: str | None = None
    body_id: str | None = None
    profile_revision: str | None = None
    idempotency_key: str | None = None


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
    responses: Mapping[int, Validator]
    problem: Validator


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON member")
    return result


def _integer(number: str) -> int:
    value = int(number)
    if abs(value) >= 2**53:
        raise ValueError("integer outside interoperable range")
    return value


def _finite(number: str) -> float:
    value = float(number)
    if not math.isfinite(value):
        raise ValueError("non-finite JSON number")
    if value.is_integer() and abs(value) >= 2**53:
        raise ValueError("integer outside interoperable range")
    try:
        if Decimal(number) != Decimal(repr(value)):
            raise ValueError("JSON number loses precision in binary64")
    except InvalidOperation as exc:
        raise ValueError("invalid decimal token") from exc
    return value


_INVALID_UNICODE = re.compile(
    r"[\ud800-\udfff\ufdd0-\ufdef"
    + "".join(chr(plane * 65536 + n) for plane in range(17) for n in (65534, 65535))
    + "]"
)


def _check_unicode(value: Any) -> None:
    if isinstance(value, str) and _INVALID_UNICODE.search(value):
        raise ValueError("invalid I-JSON Unicode scalar")
    if isinstance(value, list):
        for item in value:
            _check_unicode(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            _check_unicode(key)
            _check_unicode(item)


def _parse(raw: bytes) -> Any:
    value = json.loads(
        raw.decode("utf-8"),
        parse_int=_integer,
        parse_constant=_finite,
        parse_float=_finite,
        object_pairs_hook=_json_object,
    )
    if not raw.isascii() or b"\\u" in raw:
        _check_unicode(value)
    return value


def _matches(op: Operation, req: PreparedRequest, value: Any) -> bool:
    version = "1.0.0"
    if op == "listCapabilities":
        return all(card["protocol_version"] == version for card in value)
    if value["protocol_version"] != version:
        return False
    if (
        op == "createExecution"
        and value.get("idempotency_key", req.expected.idempotency_key)
        != req.expected.idempotency_key
    ):
        return False
    if op == "lookupInvocation" and "execution_id" not in value:
        evidence = value["core_evidence"]
        requested = req.query.get("resource_ids", ())
        if requested and not set(requested) <= {
            row["resource_id"] for row in evidence.get("resources", [])
        }:
            return False
        if req.query.get("body_id") and "body_ref" not in evidence:
            return False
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
        result["execution_id"] == value["execution_id"]
        and result["body_ref"] == body
        and result["protocol_version"] == version
        and result.get("invocation_id", value["invocation_id"])
        == value["invocation_id"]
        and result["evidence"]["controller_summary"]["execution_id"]
        == value["execution_id"]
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
                    {
                        int(code): content(response)
                        for code, response in responses.items()
                        if code.isdecimal() and 200 <= int(code) < 300
                    },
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
                else:
                    payload = jcs_bytes(plain_json(body))
                body = _parse(payload)
                spec.request.validate(body)
            except LocalContractError:
                raise
            except (ValueError, RecursionError) as exc:
                raise LocalContractError("invalid request body") from exc
            if body["protocol_version"] != "1.0.0":
                raise LocalContractError("unsupported protocol version")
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
            body["idempotency_key"] if op == "createExecution" else None,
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
        status = getattr(raw, "status", None)
        if (
            not isinstance(status, int)
            or isinstance(status, bool)
            or not 100 <= status <= 599
        ):
            return UncertainTransport(
                op, None, "io", None, safe_advice(policy, op, None)
            )
        buffer = getattr(raw, "body", None)
        try:
            if not isinstance(buffer, (bytes, bytearray, memoryview)):
                raise TypeError("expected a byte buffer")
            body = bytes(buffer)
        except (TypeError, ValueError, BufferError):
            return UncertainTransport(
                op, status, "json", None, safe_advice(policy, op, status)
            )
        content_type = getattr(raw, "media_type", None)
        media = (
            content_type.partition(";")[0].strip().lower()
            if isinstance(content_type, str)
            else None
        )
        if not 200 <= status < 300:
            problem = None
            if media == "application/problem+json":
                try:
                    diagnostic = _parse(body)
                    spec.problem.validate(diagnostic)
                    if diagnostic["status"] == status:
                        problem = diagnostic
                except (ValueError, RecursionError):
                    pass
            return UncertainTransport(
                op, status, "non_2xx", problem, safe_advice(policy, op, status)
            )
        reason: Failure
        if status not in spec.responses:
            reason = "correlation"
        elif media != "application/json":
            reason = "media"
        else:
            try:
                value = _parse(body)
                spec.responses[status].validate(value)
            except LocalContractError:
                reason = "schema"
            except (ValueError, RecursionError):
                reason = "json"
            else:
                if _matches(op, request, value):
                    return Valid(_TOKEN, body, op)
                reason = "correlation"
        return UncertainTransport(
            op, status, reason, None, safe_advice(policy, op, status)
        )
