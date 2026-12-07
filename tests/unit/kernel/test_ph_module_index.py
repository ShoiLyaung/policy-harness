import ast
import re
from importlib.util import resolve_name
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PACKAGE = ROOT / "packages/harness-core"


def test_module_index_includes_shared_model():
    section = (
        (PACKAGE / "CLAUDE.md")
        .read_text()
        .split("## 相关文件清单\n", 1)[1]
        .split("\n## ", 1)[0]
        .strip()
    )
    assert "[model.py](src/policy_harness/model.py)" in section
    assert "\n\n- " not in section
    for path in (PACKAGE / "src/policy_harness").rglob("*.py"):
        if path.name != "__init__.py" and "modules" not in path.parts:
            assert f"({path.relative_to(PACKAGE)})" in section
    for index in (ROOT / "CLAUDE.md", PACKAGE / "CLAUDE.md"):
        for target in re.findall(r"\[[^\]]+\]\(([^)]+)\)", index.read_text()):
            path = target.split("#", 1)[0]
            assert (index.parent / path).is_file(), (index, target)


def imports(path, package):
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = resolve_name("." * node.level + (node.module or ""), package)
            yield from (base + "." + alias.name for alias in node.names)
        elif isinstance(node, ast.Call) and node.args:
            func = node.func
            name = getattr(func, "id", None) or getattr(func, "attr", None)
            arg = node.args[0]
            if (
                name in ("import_module", "__import__")
                and isinstance(arg, ast.Constant)
                and isinstance(arg.value, str)
            ):
                yield resolve_name(arg.value, package)


def test_kernel_and_modules_have_no_implementation_imports_across_owners():
    source = PACKAGE / "src"
    for file in (source / "policy_harness").rglob("*.py"):
        parts = file.relative_to(source).parts
        owner = parts[2] if parts[1] == "modules" and len(parts) > 3 else None
        for name in imports(file, ".".join(parts[:-1])):
            if name == "policy_harness.modules" or name.startswith(
                "policy_harness.modules."
            ):
                assert owner and name.split(".")[2:3] == [owner], (file, name)
