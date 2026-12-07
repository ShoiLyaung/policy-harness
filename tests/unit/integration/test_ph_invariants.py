"""Executable index of Core evidence and simulated body/Monitor ownership."""

from importlib import import_module

import pytest

INDEX = {
    "I1": (
        "integration.test_ph_scn_a01::test_scn_f01_lost",
        "modules.reconcile.test_ph_reconcile::test_reconcile_absence_requires_fresh_proof",
        "integration.test_ph_transport_invariance::test_transport_invariance_200_seeds",
    ),
    "I2": (
        "integration.test_ph_scn_a02::test_scn_f02b_quarantine",
        "modules.reconcile.test_ph_reconcile::test_reconcile_too_late",
        "modules.reconcile.test_ph_reconcile::test_reconcile_idempotent_create_and_cancel",
    ),
    "I3": ("integration.test_ph_registry_resolver::test_registry_resolver_conflicting_grant",),
    "I4": (
        "integration.test_ph_scn_a01::test_a01_normal",
        "integration.test_ph_registry_resolver::test_registry_resolver_requires_proven_token",
    ),
    "I5": (
        "kernel.test_ph_verifier::test_verifier_reobserves_unknown",
        "kernel.test_ph_verifier::test_verifier_wrong_object",
        "integration.test_ph_scn_a02::test_scn_a02_late_red_success",
    ),
    "I6": (
        "modules.resolver.test_ph_registry_resolver::test_registry_resolver_bindings",
        "modules.resolver.test_ph_outbox::test_outbox_stale_frozen_grounding",
    ),
    "I7": (
        "integration.test_ph_registry_resolver::test_registry_resolver_provider_metadata_and_resource_names",
    ),
    "I8": (
        "integration.test_ph_interrupt_isolation::test_interrupt_isolation_stalled_planner",
        "integration.test_ph_inbox::test_inbox_baseline_scope",
    ),
    "I9": (
        "modules.reconcile.test_ph_reconcile::test_reconcile_idempotent_create_and_cancel",
        "integration.test_ph_crash_matrix::test_crash_matrix_cancel_merge",
    ),
}


@pytest.mark.parametrize(
    "invariant", [pytest.param(k, marks=pytest.mark.invariant(k)) for k in INDEX]
)
def test_invariant_evidence(invariant):
    for node in INDEX[invariant]:
        module, func = node.split("::")
        assert callable(getattr(import_module(".." + module, __package__), func))
    if invariant in ("I3", "I4", "I8"):
        from ..fakes.monitor import FakeMonitor
        from ..fakes.s0 import FakeS0

        assert callable(FakeS0.activate)
        if invariant == "I8":
            assert callable(FakeMonitor.interrupt)
        print(
            invariant,
            "M1 不验证",
            "FakeMonitor → FakeS0" if invariant == "I8" else "FakeS0",
        )


def test_invariant_index_complete():
    assert set(INDEX) == {f"I{n}" for n in range(1, 10)}
