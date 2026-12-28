# Component: Spindle Architecture
# File: test_import_boundaries.py
# Description: AST-based import boundary tests enforcing schema layer isolation.

"""Import boundary verification for spindle_core.schema.

Enforces an allowlist of permitted imports across all schema modules:
- Python standard library (via sys.stdlib_module_names)
- pydantic
- yaml
- spindle_core.schema.*
- spindle_core.callspec.*

Any other import fails naming the offending file and imported module.
"""

from __future__ import annotations

import ast
from pathlib import Path
import sys
import pytest


def _is_allowed_import(module_name: str) -> bool:
    root = module_name.split(".")[0]
    if root in sys.stdlib_module_names:
        return True
    if root in ("pydantic", "yaml"):
        return True
    if module_name.startswith("spindle_core.schema") or module_name.startswith(
        "spindle_core.callspec"
    ):
        return True
    return False


def _resolve_import_from(package: str, level: int, module: str | None) -> str:
    if level == 0:
        return module or ""
    pkg_parts = package.split(".")
    # level 1 is relative to current package, level 2 is parent, etc.
    cutoff = len(pkg_parts) - (level - 1)
    base = ".".join(pkg_parts[:cutoff])
    return f"{base}.{module}" if module else base


def test_schema_import_boundaries() -> None:
    # Discover all python files in spindle_core/schema
    schema_dir = Path(__file__).parent.parent.parent / "src" / "spindle_core" / "schema"
    py_files = sorted(schema_dir.glob("*.py"))
    assert py_files, f"No schema files found in {schema_dir}"

    package = "spindle_core.schema"
    violations: list[str] = []

    for file_path in py_files:
        tree = ast.parse(file_path.read_text(), filename=str(file_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if not _is_allowed_import(alias.name):
                        violations.append(
                            f"{file_path.name}: disallowed import '{alias.name}'"
                        )
            elif isinstance(node, ast.ImportFrom):
                resolved = _resolve_import_from(package, node.level, node.module)
                if not _is_allowed_import(resolved):
                    violations.append(
                        f"{file_path.name}: disallowed import '{resolved}'"
                    )

    assert not violations, "Import boundary violations found:\n" + "\n".join(violations)


SPINDLE_BOUNDARY_RULES: dict[str, frozenset[str]] = {
    "engine": frozenset(),
    "orchestrator": frozenset({"engine"}),
    "persistence": frozenset({"engine", "orchestrator", "schema"}),
    "streams": frozenset({"engine", "orchestrator"}),
    "sweeper.py": frozenset({"engine", "orchestrator"}),
}


def _resolve_import_from_targets(
    package_parts: tuple[str, ...], level: int, module: str | None, names: list[str]
) -> tuple[list[str], bool]:
    """Resolve an ast.ImportFrom node to dotted target names; returns (targets, escaped)."""
    if level == 0:
        if not module:
            return [], False
        if module == "spindle_core":
            return [f"spindle_core.{name}" for name in names], False
        return [module], False

    cutoff = len(package_parts) - (level - 1)
    if cutoff <= 0:
        return [], True

    base = ".".join(package_parts[:cutoff])
    if module:
        return [f"{base}.{module}"], False
    return [f"{base}.{name}" for name in names], False


def _is_allowed_spindle_import(target: str, allowed_packages: frozenset[str]) -> bool:
    parts = target.split(".")
    if parts[0] != "spindle_core":
        return True
    if len(parts) == 1:
        return False
    return parts[1] in allowed_packages


def _find_spindle_import_violations(
    src_root: Path, rules: dict[str, frozenset[str]]
) -> list[str]:
    """Recursively scan configured spindle_core targets for disallowed spindle_core imports."""
    violations: list[str] = []
    for entry, allowed_deps in rules.items():
        target_path = src_root / entry
        if target_path.is_dir():
            py_files = sorted(target_path.rglob("*.py"))
            allowed_packages = allowed_deps | frozenset({entry})
        elif target_path.is_file():
            py_files = [target_path]
            allowed_packages = allowed_deps
        else:
            py_files = []
            allowed_packages = allowed_deps

        assert py_files, f"No Python files found for boundary target {target_path}"

        for file_path in py_files:
            rel = file_path.relative_to(src_root)
            package_parts = ("spindle_core",) + rel.parts[:-1]
            tree = ast.parse(
                file_path.read_text(encoding="utf-8"), filename=str(file_path)
            )
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if not _is_allowed_spindle_import(alias.name, allowed_packages):
                            violations.append(
                                f"{rel}:{node.lineno}: disallowed import '{alias.name}'"
                            )
                elif isinstance(node, ast.ImportFrom):
                    names = [alias.name for alias in node.names]
                    targets, escaped = _resolve_import_from_targets(
                        package_parts, node.level, node.module, names
                    )
                    if escaped:
                        violations.append(
                            f"{rel}:{node.lineno}: relative import escapes spindle_core"
                        )
                        continue
                    for resolved in targets:
                        if not _is_allowed_spindle_import(resolved, allowed_packages):
                            violations.append(
                                f"{rel}:{node.lineno}: disallowed import '{resolved}'"
                            )
    return violations


def test_spindle_core_import_boundaries() -> None:
    src_root = Path(__file__).parent.parent.parent / "src" / "spindle_core"
    violations = _find_spindle_import_violations(src_root, SPINDLE_BOUNDARY_RULES)
    assert not violations, "Import boundary violations found:\n" + "\n".join(violations)


def test_spindle_boundary_checker_detects_synthetic_violations(tmp_path: Path) -> None:
    src_root = tmp_path / "spindle_core"
    files = {
        "engine/sub/good.py": (
            "import os\n"
            "import pydantic\n"
            "from .. import states\n"
        ),
        "engine/sub/bad_abs.py": "from spindle_core.streams import keys\n",
        "engine/root_import.py": "import spindle_core\n",
        "engine/escape.py": "from ... import outside\n",
        "orchestrator/bad_from_root.py": "from spindle_core import streams\n",
        "persistence/sub/bad_nested_rel.py": "from ...api import sagas\n",
        "streams/bad_parent_rel.py": "from .. import config\n",
        "sweeper.py": (
            "from . import engine\n"
            "from . import persistence\n"
        ),
    }
    for rel_path, source in files.items():
        full_path = src_root / rel_path
        full_path.parent.mkdir(parents=True, exist_ok=True)
        full_path.write_text(source, encoding="utf-8")

    violations = _find_spindle_import_violations(src_root, SPINDLE_BOUNDARY_RULES)
    joined = "\n".join(violations)

    assert "engine/sub/good.py" not in joined
    assert "engine/sub/bad_abs.py:1: disallowed import 'spindle_core.streams'" in joined
    assert "engine/root_import.py:1: disallowed import 'spindle_core'" in joined
    assert "engine/escape.py:1: relative import escapes spindle_core" in joined
    assert "orchestrator/bad_from_root.py:1: disallowed import 'spindle_core.streams'" in joined
    assert "persistence/sub/bad_nested_rel.py:1: disallowed import 'spindle_core.api'" in joined
    assert "streams/bad_parent_rel.py:1: disallowed import 'spindle_core.config'" in joined
    assert "sweeper.py:2: disallowed import 'spindle_core.persistence'" in joined
    assert "spindle_core.engine" not in joined
    assert len(violations) == 7
