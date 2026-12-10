"""Compile the ECMA-262 pattern subset used by the v1 bundle."""

import re
from collections.abc import Iterator
from functools import cache
from typing import Any

from jsonschema import ValidationError  # type: ignore[import-untyped]

from .errors import ContractConfigError

_SPACES = r"\x09-\x0d\x20\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
_MEMBERS = {"d": "0-9", "w": "A-Za-z0-9_", "s": _SPACES}
# Consume only supported grammar. Unrecognized escapes, flags and assertions fail closed.
_TOKEN = re.compile(
    r"\[\^?(?:\\[dDsSwW$]|[a-zA-Z0-9_.+$-])+\]|\\[dDsSwW.$]"
    r"|\(\?:|\((?!\?)|[)|^$]|[+*?]|\{[0-9]+(?:,[0-9]+)?\}|[a-zA-Z0-9_:@/#-]+"
)
_CLASS_ATOM = re.compile(r"[A-Za-z0-9]-[A-Za-z0-9]|\\[dDsSwW$]|[A-Za-z0-9_.+$-]")


def _shorthand(key: str) -> str:
    return "[" + ("^" if key.isupper() else "") + _MEMBERS[key.lower()] + "]"


def _character_class(token: str) -> str:
    negative = token.startswith("[^")
    content = token[2:-1] if negative else token[1:-1]
    alternatives = []
    for match in _CLASS_ATOM.finditer(content):
        atom = match.group()
        if atom.startswith("\\") and atom[1].lower() in _MEMBERS:
            alternatives.append(_shorthand(atom[1]))
        elif atom == "-" and match.start() != 0 and match.end() != len(content):
            raise ValueError("unsupported character range")
        elif len(atom) == 3:
            alternatives.append("[" + atom + "]")
        else:
            alternatives.append(re.escape(atom[-1]))
    union = "(?:" + "|".join(alternatives) + ")"
    return "(?:(?!" + union + r")[\s\S])" if negative else union


@cache
def compile_pattern(pattern: str) -> re.Pattern[str]:
    parts = []
    offset = 0
    quantified = False
    try:
        while offset < len(pattern):
            match = _TOKEN.match(pattern, offset)
            if match is None:
                raise ValueError(f"unsupported construct at offset {offset}")
            token = match.group()
            repetition = token in ("*", "+", "?") or token.startswith("{")
            if quantified and repetition:
                raise ValueError("unsupported adjacent quantifiers")
            quantified = repetition
            if token.startswith("["):
                token = _character_class(token)
            elif token.startswith("\\") and token[1].lower() in _MEMBERS:
                token = _shorthand(token[1])
            elif token == "$":
                token = r"\Z"
            parts.append(token)
            offset = match.end()
        return re.compile("".join(parts))
    except (ValueError, OverflowError, re.error) as exc:
        raise ContractConfigError(
            f"unsupported contract pattern {pattern!r}: {exc}"
        ) from exc


def check_patterns(node: object) -> None:
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "pattern":
                if not isinstance(value, str):
                    raise ContractConfigError("pattern must be a string")
                compile_pattern(value)
            else:
                check_patterns(value)
    elif isinstance(node, list):
        for item in node:
            check_patterns(item)


def validate_pattern(
    validator: Any, pattern: str, value: object, schema: object
) -> Iterator[Any]:
    if isinstance(value, str) and not compile_pattern(pattern).search(value):
        yield ValidationError(f"{value!r} does not match {pattern!r}")
