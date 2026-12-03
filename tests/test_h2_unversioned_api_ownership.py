from __future__ import annotations

import ast
from pathlib import Path

from mainline_boundary_helpers import PACKAGE_DIR, iter_imported_modules


ROOT = Path(__file__).resolve().parents[1]
MAINLINE_ROOTS = (
    "platform", "domain", "research", "catalog", "data_plane",
    "evidence", "extensions", "runtime", "operations", "packages",
)
FORBIDDEN_IMPORT_PREFIXES = (
    "research_pipeline.v2",
    "research_pipeline.contracts",
    "research_pipeline.core",
    "research_pipeline.data",
    "research_pipeline.engines",
    "research_pipeline.execution",
    "research_pipeline.experiments",
    "research_pipeline.factors",
    "research_pipeline.intraday",
    "research_pipeline.market",
    "research_pipeline.metrics",
    "research_pipeline.ml",
    "research_pipeline.performance",
    "research_pipeline.portfolio",
    "research_pipeline.projects",
    "research_pipeline.recipes",
    "research_pipeline.risk",
    "research_pipeline.runners",
    "research_pipeline.simulation",
)


def test_unversioned_capability_owners_and_replacement_tests_exist() -> None:
    owner_tests = {
        ("catalog", "data_plane", "runtime"): (
            "tests/test_mainline_architecture_boundary.py",
            "tests/test_catalog_cli.py",
            "tests/test_data_plane_query_ir.py",
            "tests/test_runtime_research_integration.py",
        ),
        ("domain", "runtime", "research"): (
            "tests/test_mainline_time_domain.py",
            "tests/test_corporate_actions.py",
            "tests/test_lean_futures_results.py",
            "tests/test_runtime_research_integration.py",
        ),
        ("evidence", "packages"): (
            "tests/test_generic_lifecycle.py",
            "tests/test_mainline_research_package.py",
        ),
    }
    for owners, tests in owner_tests.items():
        assert all((PACKAGE_DIR / owner).is_dir() for owner in owners)
        assert all((ROOT / test).is_file() for test in tests)


def test_unversioned_mainline_does_not_import_migration_or_legacy_owners() -> None:
    violations: list[str] = []
    for root_name in MAINLINE_ROOTS:
        for path in (PACKAGE_DIR / root_name).rglob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for imported in iter_imported_modules(path, tree):
                if any(imported == prefix or imported.startswith(f"{prefix}.") for prefix in FORBIDDEN_IMPORT_PREFIXES):
                    violations.append(f"{path.relative_to(PACKAGE_DIR)} -> {imported}")
    assert violations == []


def test_current_catalog_release_has_no_packaged_private_definitions() -> None:
    assert not (PACKAGE_DIR / "catalog/default_lock").exists()
    assert not (PACKAGE_DIR / "catalog/definitions").exists()
