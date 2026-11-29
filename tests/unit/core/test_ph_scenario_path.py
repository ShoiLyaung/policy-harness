import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml


@pytest.mark.parametrize("required", [False, True])
def test_missing_scenario_probe(tmp_path, required):
    fixtures = Path(__file__).resolve().parents[1] / "conftest.py"
    # Register the real fixtures through an importable plugin in the child only.
    (tmp_path / "test_probe.py").write_text(
        "def test_probe(scenarios_dir):\n    assert scenarios_dir.is_dir()\n"
    )
    missing = tmp_path / "missing"
    env = dict(os.environ, PH_SCENARIOS_DIR=str(missing), PYTHONDONTWRITEBYTECODE="1")
    env["PYTHONPATH"] = os.pathsep.join(
        [
            str(fixtures.parent.parent),
            str(fixtures.parents[2] / "packages/harness-core/src"),
        ]
    )
    env.pop("PH_REQUIRE_SCENARIOS", None)
    if required:
        env["PH_REQUIRE_SCENARIOS"] = "1"
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "unit.conftest", "-rs", "test_probe.py"],
        check=False,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == (1 if required else 0), result.stdout + result.stderr
    assert str(missing) in result.stdout
    assert ("1 error" if required else "1 skipped") in result.stdout


def test_scn_cases_present(scenarios_dir):
    for case in ("A01", "A02"):
        path = scenarios_dir / "cases" / f"{case}.yaml"
        assert yaml.safe_load(path.read_text())["scenario_id"] == case
