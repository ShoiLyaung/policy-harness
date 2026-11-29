"""RFC 8785 projections used by capability and phase digests."""

from collections.abc import Mapping
from hashlib import sha256
from typing import Any, cast

import rfc8785

from .contracts.errors import LocalContractError


def plain_json(value: object) -> Any:
    """Copy a caller's JSON-compatible containers into native dicts and lists."""
    if isinstance(value, Mapping):
        result = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise LocalContractError("JSON object keys must be strings")
            result[key] = plain_json(item)
        return result
    if isinstance(value, (list, tuple)):
        return [plain_json(item) for item in value]
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    raise LocalContractError(f"unsupported JSON value: {type(value).__name__}")


def jcs_bytes(obj: object) -> bytes:
    try:
        # rfc8785 rejects integers outside the interoperable range, including nested ones.
        return rfc8785.dumps(cast(Any, obj))
    except (rfc8785.CanonicalizationError, UnicodeError, RecursionError) as exc:
        raise LocalContractError(str(exc)) from exc


def sha256_digest(obj: object) -> str:
    return "sha256:" + sha256(jcs_bytes(obj)).hexdigest()


def schema_digest(card: Mapping[str, object]) -> str:
    return sha256_digest({k: v for k, v in card.items() if k != "schema_digest"})


def brief_content_digest(brief: Mapping[str, Any]) -> str:
    projection = {
        k: v
        for k, v in brief.items()
        if k not in {"content_digest", "sent_at", "valid_until"}
    }
    for key, omitted in (("phase", "execution_id"), ("producer", "sequence")):
        projection[key] = {k: v for k, v in brief[key].items() if k != omitted}
    return sha256_digest(projection)
