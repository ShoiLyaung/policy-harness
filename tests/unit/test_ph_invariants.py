from importlib import import_module

import pytest

from .fakes.monitor import FakeMonitor
from .fakes.s0 import FakeS0

# Keep ownership explicit for reviewers and ensure each referenced test is collectable.
INDEX = {
    "I1": (
        ("test_ph_reconcile", "test_reconcile_absence_requires_fresh_complete_read"),
    ),
    "I2": (("test_ph_scn_a02", "test_f02b_partial_clearance_before_reuse"),),
    "I3": (("test_ph_outbox", "test_outbox_conflicting_scope_stays_fenced"),),
    "I4": (
        ("test_ph_scn_a01", "test_a01_normal"),
        ("test_ph_registry_resolver", "test_handoff_rejects_unusable_token"),
    ),
    "I5": (("test_ph_scn_a02", "test_a02_stale_terminal_cannot_commit"),),
    "I6": (("test_ph_registry_resolver", "test_registry_resolver_evidence_gate"),),
    "I7": (("test_ph_registry_resolver", "test_registry_resolver_generic_dispatch"),),
    "I8": (
        ("test_ph_interrupt_isolation", "test_interrupt_isolation_stalled_planner"),
    ),
    "I9": (("test_ph_reconcile", "test_reconcile_create_identity_and_cancel_merge"),),
}
EXTERNAL = {
    "I3": FakeS0.reserve,
    "I4": FakeS0.settle,
    "I8": (FakeMonitor.request_hold, FakeS0.protect),
}


def test_invariant_index_complete():
    assert set(INDEX) == {f"I{n}" for n in range(1, 10)}


@pytest.mark.parametrize("invariant", list(INDEX))
def test_invariant_index(invariant):
    for module, name in INDEX[invariant]:
        assert callable(getattr(import_module("." + module, __package__), name))
    if invariant in EXTERNAL:
        print(invariant, "M1 不验证", EXTERNAL[invariant])
        assert EXTERNAL[invariant]


def test_scn_vector_ownership(scenarios_dir):
    from .scenario.loader import load_case
    from .scenario.ownership import LOCAL, ownership

    rows = [
        row
        for case in ("A01", "A02")
        for row in ownership(load_case(scenarios_dir, case))
    ]
    local = {(f, a) for f, a, owner in rows if owner == "M1 不验证"}
    assert local == {(f, a) for f, aliases in LOCAL.items() for a in aliases}
    assert {(f, a) for f, a, owner in rows if owner == "must pass"} >= {
        ("F01", "lookup_read"),
        ("F01b", "deny"),
        ("F02a", "resume"),
        ("F02b", "reuse"),
    }
