import os
from pathlib import Path

import pytest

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
def guarded_client():
    from functools import partial

    from policy_harness.s1.client import CoreExecutionClient

    return partial(CoreExecutionClient, freeze_mutation=lambda request: request)
