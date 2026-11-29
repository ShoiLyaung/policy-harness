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
