"""Time comparisons and identity allocation at the Core boundary."""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Generic, Protocol, TypeVar, cast
from uuid import NAMESPACE_URL, uuid4, uuid5

from .contracts.patterns import compile_pattern

T = TypeVar("T")


@dataclass(frozen=True)
class Key(Generic[T]):
    name: str


class Slots:
    def __init__(self, initial: "Slots | None" = None) -> None:
        self._values: dict[str, tuple[object, object]] = (
            dict(initial._values) if initial is not None else {}
        )

    def provide(self, key: Key[T], value: T) -> None:
        if key.name in self._values:
            raise ValueError(f"duplicate provider: {key.name}")
        self._values[key.name] = (key, value)

    def require(self, key: Key[T]) -> T:
        identity, value = self._values[key.name]
        if identity is not key:
            raise ValueError(f"key type mismatch: {key.name}")
        return cast(T, value)

    def get(self, key: Key[T], default: T) -> T:
        identity, value = self._values.get(key.name, (key, default))
        if identity is not key:
            raise ValueError(f"key type mismatch: {key.name}")
        return cast(T, value)


@dataclass(frozen=True)
class Settings:
    contracts_dir: Path | None = None
    seed: int | None = None
    poll_ns: int = 10_000_000
    age_ms: int = 250
    options: Slots = field(default_factory=Slots)
    max_replans: int = 2
    unknown_reverifies: int = 3
    feedback_window: int = 8

    def __post_init__(self) -> None:
        if min(self.max_replans, self.unknown_reverifies, self.feedback_window) < 0:
            raise ValueError("planner and verification limits must be nonnegative")


def _require_identifier(value: str) -> None:
    if not compile_pattern(r"^[^\s]+$").fullmatch(value):
        raise ValueError("expected a nonempty identifier without whitespace")


@dataclass(frozen=True)
class Stamp:
    t: int
    clock_domain: str
    uncertainty_ms: int | None = None

    @classmethod
    def from_wire(cls, value: Mapping[str, Any]) -> "Stamp":
        token = value["t"]
        if not isinstance(token, str) or not re.fullmatch(r"0|[1-9][0-9]{0,19}", token):
            raise ValueError("invalid decimal timestamp")
        return cls(int(token), value["clock_domain"], value.get("uncertainty_ms"))

    def __post_init__(self) -> None:
        if not 0 <= self.t < 2**64 or (self.uncertainty_ms or 0) < 0:
            raise ValueError("expected uint64 nanoseconds and nonnegative uncertainty")
        _require_identifier(self.clock_domain)


@dataclass(frozen=True)
class Interval:
    lower: int
    upper: int


@dataclass(frozen=True)
class ClockMapping:
    source: str
    target: str
    offset_ns: int
    error_ns: int

    def __post_init__(self) -> None:
        _require_identifier(self.source)
        _require_identifier(self.target)
        if self.error_ns < 0 or self.source == self.target:
            raise ValueError("expected distinct domains and a nonnegative error bound")


class Clock(Protocol):
    def now(self) -> Stamp: ...
    def bounds(self, stamp: Stamp, domain: str) -> Interval | None: ...


class ManualClock:
    def __init__(self, start: Stamp, mappings: tuple[ClockMapping, ...] = ()) -> None:
        self._now = start
        self._transforms: dict[tuple[str, str], tuple[int, int]] = {}
        for m in mappings:
            if (m.source, m.target) in self._transforms:
                raise ValueError("ambiguous clock mapping")
            self._transforms[m.source, m.target] = (m.offset_ns, m.error_ns)
            self._transforms[m.target, m.source] = (-m.offset_ns, m.error_ns)

    def now(self) -> Stamp:
        return self._now

    def advance(self, ns: int) -> None:
        if ns < 0:
            raise ValueError("clock cannot rewind")
        s = self._now
        self._now = Stamp(s.t + ns, s.clock_domain, s.uncertainty_ms)

    def bounds(self, stamp: Stamp, domain: str) -> Interval | None:
        offset, error = 0, (stamp.uncertainty_ms or 0) * 1_000_000
        if stamp.clock_domain != domain:
            transform = self._transforms.get((stamp.clock_domain, domain))
            if transform is None:
                return None
            offset, mapping_error = transform
            error += mapping_error
        center = stamp.t + offset
        return Interval(center - error, center + error)


def definitely_before(a: Stamp, b: Stamp, clock: Clock) -> bool | None:
    left, right = clock.bounds(a, b.clock_domain), clock.bounds(b, b.clock_domain)
    if left is None or right is None:
        return None
    return left.upper < right.lower


def is_fresh(sample: Stamp, max_age_ns: int, clock: Clock) -> bool:
    now = clock.now()
    observed = clock.bounds(sample, now.clock_domain)
    current = clock.bounds(now, now.clock_domain)
    if observed is None or current is None or observed.lower > current.upper:
        return False
    return 0 <= current.upper - observed.lower <= max_age_ns


class IdSource:
    """Restore the committed high-water mark with the seed to resume a test run."""

    def __init__(self, seed: int | None = None, high_water: int = 0) -> None:
        if high_water < 0:
            raise ValueError("negative allocation counter")
        self.seed = seed
        self.high_water = high_water

    def new(self, kind: str) -> str:
        _require_identifier(kind)
        self.high_water += 1
        if self.seed is None:
            return f"{kind}.{uuid4()}"
        identity = uuid5(
            NAMESPACE_URL, f"policy-harness/{self.seed}/{self.high_water}/{kind}"
        )
        return f"{kind}.{identity}"
