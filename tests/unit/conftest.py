import os
import random
from pathlib import Path

import pytest
from policy_harness.runtime import IdSource, ManualClock, Settings, Stamp

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def contracts():
    return ROOT / "contracts/v1"


@pytest.fixture
def scenarios_dir():
    configured = Path(os.environ.get("PH_SCENARIOS_DIR", "../docs/design/scenarios"))
    path = (ROOT / configured).resolve()
    if not path.is_dir():
        message = f"scenario directory missing: {path}"
        if os.environ.get("PH_REQUIRE_SCENARIOS") == "1":
            pytest.fail(message)
        pytest.skip(message)
    return path


@pytest.fixture
def clock():
    return ManualClock(Stamp(0, "sim"))


@pytest.fixture
def seed(request):
    value = int(os.environ.get("PH_TEST_SEED", "4271"))
    request.node.add_report_section("call", "random seed", str(value))
    return value


@pytest.fixture
def ids(seed):
    return IdSource(seed)


@pytest.fixture
def fault_rng(seed):
    return random.Random(seed)


@pytest.fixture(scope="session")
def operations(contracts):
    from policy_harness.contracts.operations import Operations
    from policy_harness.contracts.registry import ContractRegistry

    return Operations(ContractRegistry.load(contracts))


@pytest.fixture
def example(contracts):
    import json

    def load(name):
        return json.loads((contracts / "examples" / f"{name}.json").read_bytes())

    return load


@pytest.fixture
def port():
    from unittest.mock import Mock

    from policy_harness.s1.port import S1Transport

    return Mock(spec=S1Transport)


@pytest.fixture
def rig_modules():
    return None


@pytest.fixture
def original_pick():
    return False


@pytest.fixture
def rig_config():
    return Settings()


@pytest.fixture
def rig(tmp_path, contracts, clock, ids, rig_modules, original_pick, rig_config):
    from .fakes.rig import Rig

    instance = Rig(
        tmp_path / "core.sqlite",
        contracts,
        clock,
        ids,
        rig_modules,
        original_pick=original_pick,
        config=rig_config,
    )
    try:
        yield instance
    finally:
        instance.store.close()


@pytest.fixture
def guarded_client(tmp_path):
    from functools import partial

    from policy_harness.s1.client import CoreExecutionClient
    from policy_harness.store import Store

    store = Store.open(tmp_path / "client.sqlite")
    try:
        yield partial(CoreExecutionClient, freeze_mutation=store.freeze_mutation)
    finally:
        store.close()


@pytest.fixture
def avatar(tmp_path, contracts, clock, ids, rig_modules):
    from .fakes.avatar import AvatarRig

    rig = AvatarRig(tmp_path / "avatar.sqlite", contracts, clock, ids, rig_modules)
    try:
        yield rig
    finally:
        rig.store.close()
