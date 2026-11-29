import json
import subprocess
from copy import deepcopy
from pathlib import Path

import pytest
from policy_harness.canonical import brief_content_digest, schema_digest, sha256_digest
from policy_harness.contracts.errors import LocalContractError


def node_digest(contracts, projection):
    script = contracts.parents[1] / "tests/contract/digest.cjs"
    return subprocess.run(
        ["node", script],
        input=json.dumps(projection),
        text=True,
        capture_output=True,
        check=True,
    ).stdout


def test_cards_and_briefs(contracts):
    examples = contracts / "examples"
    cards = [
        *examples.glob("capability.*.json"),
        *Path(__file__).resolve().parents[1].joinpath("cards").glob("*.json"),
    ]
    for path in sorted(cards):
        card = json.loads(path.read_bytes())
        projection = dict(card)
        del projection["schema_digest"]
        assert (
            schema_digest(card)
            == node_digest(contracts, projection)
            == card["schema_digest"]
        ), path
    for path in sorted(examples.glob("monitoring-brief.*.json")):
        brief = json.loads(path.read_bytes())
        projection = deepcopy(brief)
        for key in ("content_digest", "sent_at", "valid_until"):
            del projection[key]
        projection["phase"].pop("execution_id", None)
        del projection["producer"]["sequence"]
        assert (
            brief_content_digest(brief)
            == node_digest(contracts, projection)
            == brief["content_digest"]
        )


def test_canonical_edges(contracts):
    limit = 2**53 - 1
    obj = {"\ue000": -limit, "😀": [limit, 1e-7, -0.0]}
    assert (
        sha256_digest(obj)
        == sha256_digest(dict(reversed(obj.items())))
        == node_digest(contracts, obj)
    )
    for n in (limit + 1, -limit - 1):
        with pytest.raises(LocalContractError):
            sha256_digest({"nested": [n]})


def test_noncanonical_values_are_local_errors():
    cyclic = {}
    cyclic["self"] = cyclic
    for value in (cyclic, {"\ud800": 1}):
        with pytest.raises(LocalContractError):
            sha256_digest(value)
