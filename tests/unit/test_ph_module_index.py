from pathlib import Path


def test_module_index_includes_shared_model():
    root = Path(__file__).resolve().parents[2] / "packages/harness-core"
    section = (
        (root / "CLAUDE.md")
        .read_text()
        .split("## 相关文件清单\n", 1)[1]
        .split("\n## ", 1)[0]
        .strip()
    )
    assert "[model.py](src/policy_harness/model.py)" in section
    assert (root / "src/policy_harness/model.py").is_file()
    assert "\n\n- " not in section
