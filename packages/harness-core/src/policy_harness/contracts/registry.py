"""Offline JSON Schema resolution, rooted in one protocol bundle."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator, SchemaError, ValidationError, validators  # type: ignore[import-untyped]
from referencing import Registry
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012

from .errors import ContractConfigError, LocalContractError
from .patterns import check_patterns, validate_pattern


def _unique_by(
    validator: Any, keys: list[str], rows: object, schema: object
) -> Iterator[Any]:
    if not isinstance(rows, list):
        return
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or not all(
            isinstance(row.get(k), str) for k in keys
        ):
            continue  # Component schemas validate the ID fields.
        identity = tuple(row[k] for k in keys)
        if identity in seen:
            yield ValidationError(f"duplicate {keys}: {identity}")
            return
        seen.add(identity)


_BundleValidator = validators.extend(
    Draft202012Validator, {"pattern": validate_pattern, "x-uniqueBy": _unique_by}
)


class Validator:
    def __init__(self, schema: dict[str, Any], registry: Registry[Any]) -> None:
        self._validator = _BundleValidator(schema, registry=registry)

    def validate(self, value: object) -> None:
        try:
            self._validator.validate(value)
        except ValidationError as exc:
            raise LocalContractError(f"{exc.json_path}: {exc.message}") from exc
        except Unresolvable as exc:
            raise ContractConfigError(str(exc)) from exc


class ContractRegistry:
    def __init__(
        self, root: Path, spec: dict[str, Any], registry: Registry[Any]
    ) -> None:
        self.root = root
        self.openapi = spec
        self._base = (root / "openapi.yaml").as_uri()
        self._resources = registry
        self._cache: dict[str, Validator] = {}

    @classmethod
    def load(cls, root: Path | None = None) -> ContractRegistry:
        if root is None:
            configured = os.environ.get("PH_CONTRACTS_DIR")
            if configured is not None:
                root = Path(configured)
            else:
                root = next(
                    (
                        p / "contracts/v1"
                        for p in Path(__file__).resolve().parents
                        if (p / "contracts/v1/openapi.yaml").is_file()
                    ),
                    None,
                )
        if root is None:
            raise ContractConfigError(
                "set PH_CONTRACTS_DIR to the v1 contract directory"
            )
        root = root.resolve()
        try:
            spec = yaml.safe_load((root / "openapi.yaml").read_text())
            if not isinstance(spec, dict) or not isinstance(spec.get("paths"), dict):
                raise ContractConfigError(f"invalid OpenAPI document in {root}")
            check_patterns(spec)
            registry: Registry[Any] = Registry()
            files = sorted((root / "schemas").glob("*.schema.json"))
            if not files:
                raise ContractConfigError(f"missing schemas in {root}")
            for path in files:
                schema = json.loads(path.read_bytes())
                check_patterns(schema)
                Draft202012Validator.check_schema(schema)
                # Pin the dialect on the resource. A root $schema on descent would
                # make jsonschema.evolve select the stock keyword implementation.
                if (
                    schema.pop("$schema", None)
                    != Draft202012Validator.META_SCHEMA["$id"]
                ):
                    raise ContractConfigError(f"expected Draft 2020-12 at {path}")
                registry = registry.with_resource(
                    path.as_uri(), DRAFT202012.create_resource(schema)
                )
            return cls(root, spec, registry)
        except (OSError, ValueError, yaml.YAMLError, SchemaError) as exc:
            raise ContractConfigError(
                f"cannot load contracts at {root}: {exc}"
            ) from exc

    def compile(self, schema: dict[str, Any]) -> Validator:
        return Validator({"$id": self._base, **schema}, self._resources)

    def validate(self, ref: str, obj: object) -> None:
        """Validate an OpenAPI-relative ref such as ./schemas/common.schema.json#/$defs/Id."""
        if ref not in self._cache:
            self._cache[ref] = self.compile({"$ref": ref})
        self._cache[ref].validate(obj)
