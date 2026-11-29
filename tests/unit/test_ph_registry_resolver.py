import pytest
from policy_harness.authorization import DeploymentAuthorization
from policy_harness.model import Blocked


def test_registry_resolver_rechecks_authorization(rig):
    r = rig
    r.executor.resolver.authorization = DeploymentAuthorization(frozenset())
    r.driver.run_until_idle()
    assert r.store.task(r.task)["gap"]["status"] == "UNAUTHORIZED"
    assert r.trace == []


def test_registry_pins_and_detects_tampering(rig):
    registry = rig.registry
    card = registry.get("sim.locate_candidates")
    card["description"] = "changed"
    with pytest.raises(ValueError, match="digest"):
        registry.register(card)
    assert registry.pinned(card["schema_digest"])["description"] != "changed"
    with pytest.raises(Blocked):
        registry.get("absent")
