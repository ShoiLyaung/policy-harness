import pytest
from policy_harness.runtime import (
    ClockMapping,
    IdSource,
    Interval,
    ManualClock,
    Stamp,
    definitely_before,
    is_fresh,
)


@pytest.mark.parametrize(("delta", "expected"), [(-1, False), (0, False), (1, True)])
def test_strict_interval_boundary(clock, delta, expected):
    left = Stamp(10, "sim", 1)
    assert definitely_before(left, Stamp(1_000_010 + delta, "sim"), clock) is expected


def test_mapped_bounds_and_freshness():
    clock = ManualClock(Stamp(100, "a"), (ClockMapping("a", "b", 20, 2),))
    assert clock.bounds(Stamp(100, "a"), "b") == Interval(118, 122)
    assert clock.bounds(Stamp(120, "b"), "a") == Interval(98, 102)
    assert definitely_before(clock.now(), Stamp(0, "other"), clock) is None
    assert not is_fresh(Stamp(123, "b"), 10, clock)
    assert is_fresh(Stamp(120, "b"), 2, clock)
    clock.advance(1)
    assert not is_fresh(Stamp(120, "b"), 2, clock)


def test_seeded_resume(seed, ids):
    first = ids.new("inv")
    resumed = IdSource(seed, ids.high_water)
    assert IdSource(seed).new("inv") == first
    assert first != resumed.new("inv") == ids.new("inv")


@pytest.mark.parametrize("invalid", ["", " ", "two words", "domain\n", "id\u00a0", "id\u3000", "id\ufeff"])
def test_mapping_and_kind_identifiers(invalid, ids):
    for source, target in ((invalid, "ok"), ("ok", invalid)):
        with pytest.raises(ValueError):
            ClockMapping(source, target, 0, 0)
    with pytest.raises(ValueError):
        ids.new(invalid)
    assert ids.high_water == 0


def test_decimal_timestamp_boundaries():
    from policy_harness.model import stamp

    clock = ManualClock(Stamp(10, "local"))
    previous = Stamp.from_wire({"t": "9", "clock_domain": "local"})
    assert definitely_before(previous, clock.now(), clock)
    assert is_fresh(previous, 1, clock)
    assert not is_fresh(
        Stamp.from_wire({"t": "11", "clock_domain": "local"}), 10, clock
    )
    maximum = Stamp(2**64 - 1, "source")
    assert Stamp.from_wire(stamp(maximum)) == maximum
    with pytest.raises(ValueError):
        stamp(maximum, 1)
