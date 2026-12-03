"""正式发布核心文件、独立测试文件和构建输入的规则化清单。"""

from __future__ import annotations

import hashlib
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import tarfile
from typing import Iterable
from zipfile import ZIP_DEFLATED, ZipFile


_PROJECT_ROOT = Path(__file__).resolve().parents[1]

CORE_ROOT_FILES = (
    "CHANGELOG.md",
    "LICENSE",
    "MANIFEST.in",
    "NOTICE",
    "README.md",
    "pyproject.toml",
)
PUBLIC_ROOT_FILES = (
    ".gitattributes",
    ".gitignore",
    "ARCHITECTURE.md",
    "CHANGELOG.md",
    "CODE_OF_CONDUCT.md",
    "CONTRIBUTING.md",
    "EXTENSIONS.md",
    "LICENSE",
    "MANIFEST.in",
    "NOTICE",
    "README.md",
    "SECURITY.md",
    "THIRD_PARTY_NOTICES.md",
    "pyproject.toml",
)
BUILD_SUPPORT_FILES = (
    "release/dependency-distributions.json",
    "release/gate-a-protocol.json",
    "release/gate-test-protocol.json",
    "scripts/verify_clean_wheel.ps1",
    "tools/build_gate_c_evidence.py",
    "tools/build_release_artifacts.py",
    "tools/build_release_envelope.py",
    "tools/build_release_manifest.py",
    "tools/clean_wheel_receipt.py",
    "tools/release_allowlist.py",
    "tools/release_envelope.py",
    "tools/release_evidence_binding.py",
    "tools/release_metadata.py",
    "tools/run_release_gate_tests.py",
    "tools/run_release_workflows.py",
    "tools/wheel_source_inventory.py",
)
UNIT_CORE_TEST_FILES = (
    "tests/test_turnover_factor_example.py",
    "tests/test_custom_metric_example.py",
    "tests/test_atomic_directory.py",
    "tests/test_minute_public_inventory.py",
    "tests/test_project_operator_bundle.py",
    "tests/test_research_causal_time_contracts.py",
    "tests/test_runtime_checkpoint.py",
    "integrations/rdagent/tests/test_package_campaign_execution.py",
    "integrations/rdagent/tests/test_package_execution_isolation.py",
    "integrations/rdagent/tests/test_failure_classification.py",
)
PUBLIC_EXAMPLE_PROJECTS = (
    "turnover_factor",
    "custom_metric",
    "lean_quickstart",
    "lean_futures",
    "equity_cross_section",
    "etf_time_series",
    "event_study",
    "futures_term_structure",
)
PUBLIC_GOVERNANCE_FILES = (".github/CODEOWNERS",)
_PUBLIC_EXAMPLE_SUFFIXES = frozenset({".md", ".py", ".yaml"})
_PUBLIC_CODE_AND_DOC_SUFFIXES = frozenset({
    ".cs", ".csproj", ".gitignore", ".html", ".json", ".md", ".mjs",
    ".props", ".ps1", ".py", ".svg", ".toml", ".txt", ".yaml", ".yml", ".in",
})
_FORBIDDEN_PARTS = frozenset({
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    "__pycache__",
    "bin",
    "build",
    "dist",
    "obj",
    "release-candidate",
})
_FORBIDDEN_SUFFIXES = (
    ".db",
    ".duckdb",
    ".duckdb.wal",
    ".log",
    ".parquet",
    ".pickle",
    ".pkl",
    ".pyc",
    ".sqlite",
    ".sqlite3",
)
_FORBIDDEN_FILENAMES = frozenset({"cookies.json"})
_FORBIDDEN_RESEARCH_PACKAGE_PARTS = frozenset({
    "project_extensions",
    "research_packages",
    "retirement_migration",
})
_RETIRED_RESEARCH_MODULE_NAMES = frozenset({
    "artifact_lineage.py",
    "block_contracts.py",
    "block_runner.py",
    "candidate_reference_statistics.py",
    "candidate_reference_validity.py",
    "candidate_selection.py",
    "candidate_simulation_validity.py",
    "candidate_table.py",
    "factor_profile_execution.py",
    "factor_profile_oracle.py",
    "ff3_artifact_contracts.py",
    "ff3_oracle.py",
    "ff3_relations.py",
    "framework_binding.py",
    "monthly_labels.py",
    "parameter_targets.py",
    "parameterized_holdings.py",
    "pit_cross_sectional_panel.py",
    "random_stability_contracts.py",
    "risk_artifact_contracts.py",
    "risk_model.py",
    "risk_model_oracle.py",
    "runtime_artifact.py",
    "stock_target_simulation_support.py",
    "target_simulation.py",
})


def _require_project(project: Path) -> Path:
    root = project.resolve(strict=True)
    if (
        not (root / "pyproject.toml").is_file()
        or not (root / "src/research_pipeline").is_dir()
        or not (root / "src/factor_contracts").is_dir()
    ):
        raise ValueError(f"不是 research_pipeline 项目根: {root}")
    return root


def _is_forbidden_path(relative: PurePosixPath) -> bool:
    lowered = relative.as_posix().lower()
    return (
        relative.is_absolute()
        or ".." in relative.parts
        or any(part.lower() in _FORBIDDEN_PARTS for part in relative.parts)
        or relative.name.lower() in _FORBIDDEN_FILENAMES
        or lowered.endswith(_FORBIDDEN_SUFFIXES)
    )


def _validate_relative(path: str) -> str:
    relative = PurePosixPath(path)
    if _is_forbidden_path(relative):
        raise ValueError(f"发布清单包含禁止路径: {path}")
    return relative.as_posix()


def _scan_dir(
    root: Path,
    relative_dir: str,
    *,
    suffixes: frozenset[str] | None = None,
    names: frozenset[str] | None = None,
    exclude_prefixes: tuple[str, ...] = (),
) -> tuple[str, ...]:
    base = root / relative_dir
    if not base.is_dir():
        return ()
    collected: list[str] = []
    for path in sorted(base.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        posix = rel.as_posix()
        if _is_forbidden_path(PurePosixPath(posix)):
            continue
        if exclude_prefixes and any(posix.startswith(prefix) for prefix in exclude_prefixes):
            continue
        if names is not None and path.name in names:
            collected.append(posix)
            continue
        if suffixes is None or path.suffix.lower() in suffixes or path.name == ".gitignore":
            collected.append(posix)
    return tuple(collected)


def _lean_install_files(root: Path) -> tuple[str, ...]:
    return tuple(sorted(
        set(_scan_dir(
            root,
            "integrations/lean",
            suffixes=frozenset({".cs", ".csproj", ".md", ".props", ".ps1", ".py", ".txt"}),
            exclude_prefixes=(
                "integrations/lean/README.md",
                "integrations/lean/engine/README.md",
                "integrations/lean/engine/parquet-direct/tests/FrozenSpotRuleContracts.cs",
                "integrations/lean/engine/tests/EngineContracts.csproj",
                "integrations/lean/engine/tests/FuturesContracts.csproj",
                "integrations/lean/engine/tests/FuturesContracts.cs",
                "integrations/lean/engine/tests/Program.cs",
                "integrations/lean/engine/tests/FuturesProgram.cs",
            ),
        ))
    ))


def _public_doc_files(root: Path) -> tuple[str, ...]:
    docs = _scan_dir(root, "docs", suffixes=frozenset({".md", ".html", ".svg", ".json", ".mjs"}))
    licenses = _scan_dir(root, "licenses", suffixes=frozenset({".txt"}))
    extra = tuple(
        rel for rel in ("examples/README.md",) if (root / rel).is_file()
    )
    return tuple(sorted({*docs, *licenses, *extra}))


def _core_doc_files(root: Path) -> tuple[str, ...]:
    root_docs = tuple(
        name for name in ("ARCHITECTURE.md", "CONTRIBUTING.md", "EXTENSIONS.md", "SECURITY.md", "THIRD_PARTY_NOTICES.md")
        if (root / name).is_file()
    )
    sub_readmes = tuple(
        rel for rel in (
            "tests/README.md",
            "examples/custom_metric/README.md",
            "examples/qlib_portfolio/README.md",
            "examples/qlib_risk/README.md",
            "examples/qlib_risk/extension/README.md",
            "integrations/lean/README.md",
            "integrations/lean/engine/README.md",
            "integrations/rdagent/README.md",
        )
        if (root / rel).is_file()
    )
    rdagent_docs = _scan_dir(root, "integrations/rdagent/docs", suffixes=frozenset({".md"}))
    rdagent_example_readmes = tuple(
        path for path in _scan_dir(root, "integrations/rdagent/examples", suffixes=frozenset({".md"}))
        if path.endswith("/README.md")
    )
    return tuple(sorted({*root_docs, *_public_doc_files(root), *sub_readmes, *rdagent_docs, *rdagent_example_readmes}))


def _public_integration_files(root: Path) -> tuple[str, ...]:
    lean = _scan_dir(root, "integrations/lean", suffixes=_PUBLIC_CODE_AND_DOC_SUFFIXES)
    rdagent = _scan_dir(
        root,
        "integrations/rdagent",
        suffixes=_PUBLIC_CODE_AND_DOC_SUFFIXES,
        names=frozenset({"LICENSE", "NOTICE"}),
    )
    return tuple(sorted({*lean, *rdagent}))


def _public_example_files(root: Path) -> tuple[str, ...]:
    return _scan_dir(root, "examples", suffixes=_PUBLIC_EXAMPLE_SUFFIXES)


def _public_test_files(root: Path) -> tuple[str, ...]:
    return _scan_dir(root, "tests", suffixes=frozenset({".json", ".md", ".py", ".yaml", ".yml"}))


def _public_tool_files(root: Path) -> tuple[str, ...]:
    return _scan_dir(root, "tools", suffixes=frozenset({".json", ".md", ".py"}))


def _public_github_files(root: Path) -> tuple[str, ...]:
    return tuple(
        path
        for path in _scan_dir(
            root,
            ".github",
            suffixes=frozenset({".md", ".template", ".yml", ".yaml"}),
        )
        if path != ".github/CODEOWNERS"
    )


LEAN_INSTALL_FILES = _lean_install_files(_PROJECT_ROOT)
PUBLIC_DOC_FILES = _public_doc_files(_PROJECT_ROOT)
CORE_DOC_FILES = _core_doc_files(_PROJECT_ROOT)
PUBLIC_INTEGRATION_FILES = _public_integration_files(_PROJECT_ROOT)


def reject_release_package_path(path: str | PurePosixPath) -> str:
    """拒绝项目源码、退休迁移和已下线专用模块进入正式包。"""

    normalized = _validate_relative(PurePosixPath(path).as_posix())
    relative = PurePosixPath(normalized)
    lowered_parts = tuple(part.lower() for part in relative.parts)
    try:
        package_index = lowered_parts.index("research_pipeline")
    except ValueError:
        return normalized
    package_parts = lowered_parts[package_index + 1 :]
    if any(part in _FORBIDDEN_RESEARCH_PACKAGE_PARTS for part in package_parts):
        raise ValueError(f"正式包禁止包含项目或退休目录: {normalized}")
    if relative.name.lower() in _RETIRED_RESEARCH_MODULE_NAMES:
        raise ValueError(f"正式包禁止包含已退休专用模块: {normalized}")
    return normalized


def package_file_paths(project: Path) -> tuple[str, ...]:
    """递归收录公开包文件，包括 LEAN 子包和 Python 桥。私有 Catalog 由使用者提供。"""

    root = _require_project(project)
    result: list[str] = []
    for package_name in ("factor_contracts", "research_pipeline"):
        package_root = root / "src" / package_name
        for path in sorted(package_root.rglob("*")):
            if not path.is_file():
                continue
            relative = path.relative_to(root).as_posix()
            package_relative = path.relative_to(package_root).parts
            if (
                package_name == "research_pipeline"
                and package_relative[:2] in {("catalog", "default_lock"), ("catalog", "definitions")}
            ):
                continue
            if (
                package_name == "research_pipeline"
                and package_relative[:2] == ("domain", "rule_snapshots")
                and path.name != "minute_reference_rules.v6.json"
            ):
                continue
            if (
                package_name == "research_pipeline"
                and package_relative[:2] == ("domain", "session_policies")
                and path.name not in {"minute_reference_sessions.v6.json"}
            ):
                continue
            if (
                package_name == "research_pipeline"
                and package_relative[:2] == ("platform", "minute_capabilities")
                and path.name not in {"minute_capability_manifest.v3.json", "minute_inventory.v3.public.json"}
            ):
                continue
            if _is_forbidden_path(PurePosixPath(relative)):
                continue
            result.append(reject_release_package_path(relative))
    if not result:
        raise ValueError("正式 Python 包文件清单为空")
    return tuple(result)


def core_release_paths(project: Path) -> tuple[str, ...]:
    root = _require_project(project)
    examples = tuple(
        path
        for example in ("lean_quickstart", "lean_futures", "custom_metric", "turnover_factor")
        for path in _scan_dir(root, f"examples/{example}", suffixes=_PUBLIC_EXAMPLE_SUFFIXES)
    )
    required = (
        *CORE_ROOT_FILES,
        *_core_doc_files(root),
        *_lean_install_files(root),
        *examples,
        *package_file_paths(root),
    )
    missing = [path for path in required if not (root / path).is_file()]
    if missing:
        raise ValueError(f"正式发布核心文件缺失: {missing}")
    return tuple(sorted({_validate_relative(path) for path in required}))


def source_archive_paths(project: Path) -> tuple[str, ...]:
    root = _require_project(project)
    required = (*core_release_paths(root), *UNIT_CORE_TEST_FILES)
    missing = [path for path in required if not (root / path).is_file()]
    if missing:
        raise ValueError(f"独立测试源码文件缺失: {missing}")
    return tuple(sorted({_validate_relative(path) for path in required}))


def public_source_paths(project: Path) -> tuple[str, ...]:
    """返回独立公开仓库允许出现的文件，安装源码复用 package inventory。"""

    root = _require_project(project)
    required = (
        *PUBLIC_ROOT_FILES,
        *BUILD_SUPPORT_FILES,
        *package_file_paths(root),
        *_public_doc_files(root),
        *_public_example_files(root),
        *_public_github_files(root),
        *_public_test_files(root),
        *_public_tool_files(root),
        *_public_integration_files(root),
        "release/framework-boundary/policy.json",
    )
    governance = tuple(path for path in PUBLIC_GOVERNANCE_FILES if (root / path).is_file())
    missing = [path for path in required if not (root / path).is_file()]
    if missing:
        raise ValueError(f"公开源码清单文件缺失: {missing}")
    result = tuple(sorted({_validate_relative(path) for path in (*required, *governance)}))
    forbidden_roots = (
        "project_extensions/",
        "replacement_acceptance/",
        "research_packages/",
        "retirement_migration/",
    )
    if any(path.startswith(forbidden_roots) for path in result):
        raise ValueError("公开源码清单包含内部项目、验收或迁移材料")
    return result


def build_input_paths(project: Path, dependency_lock: Path) -> tuple[str, ...]:
    root = _require_project(project)
    dependency = dependency_lock.resolve(strict=True)
    try:
        dependency_relative = dependency.relative_to(root).as_posix()
    except ValueError as exc:
        raise ValueError("dependency lock 必须位于项目 allowlist 内") from exc
    required = (
        *source_archive_paths(root),
        *BUILD_SUPPORT_FILES,
        *public_source_paths(root),
        dependency_relative,
    )
    missing = [path for path in required if not (root / path).is_file()]
    if missing:
        raise ValueError(f"构建输入缺失: {missing}")
    return tuple(sorted({_validate_relative(path) for path in required}))


def copy_paths(project: Path, destination: Path, paths: Iterable[str]) -> None:
    root = _require_project(project)
    target_root = destination.resolve()
    target_root.mkdir(parents=True, exist_ok=True)
    for relative in sorted(set(paths)):
        normalized = _validate_relative(relative)
        source = root / normalized
        if not source.is_file():
            raise ValueError(f"发布清单文件不存在: {normalized}")
        target = target_root / normalized
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)


def file_digests(project: Path, paths: Iterable[str]) -> dict[str, str]:
    root = _require_project(project)
    return {
        relative: hashlib.sha256((root / relative).read_bytes()).hexdigest()
        for relative in sorted(set(paths))
    }


def _tracked_package_paths(project: Path) -> set[str]:
    completed = subprocess.run(
        ["git", "-C", str(project), "ls-files", "-z", "--", "src/factor_contracts", "src/research_pipeline"],
        check=True,
        capture_output=True,
    )
    result: set[str] = set()
    for raw in completed.stdout.split(b"\0"):
        if not raw:
            continue
        candidate = raw.decode("utf-8", errors="surrogateescape").replace("\\", "/")
        if not _is_forbidden_path(PurePosixPath(candidate)):
            result.add(candidate)
    return result


def allowlisted_source_dirty(project: Path, paths: Iterable[str]) -> bool:
    root = _require_project(project)
    allowed = {_validate_relative(path) for path in paths}
    allowed.update(_tracked_package_paths(root))
    prefix = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--show-prefix"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip().replace("\\", "/")
    status = subprocess.run(
        ["git", "-C", str(root), "status", "--porcelain=v1", "-z", "--untracked-files=all", "--", "."],
        check=True,
        capture_output=True,
    ).stdout
    records = status.split(b"\0")
    index = 0
    while index < len(records):
        raw = records[index]
        index += 1
        if not raw:
            continue
        entry = raw.decode("utf-8", errors="surrogateescape")
        if len(entry) < 4 or entry[2] != " ":
            raise ValueError("无法解析 Git 工作区状态")
        status_code = entry[:2]
        candidates = [entry[3:].replace("\\", "/")]
        if "R" in status_code or "C" in status_code:
            if index >= len(records) or not records[index]:
                raise ValueError("Git rename/copy 状态缺少源路径")
            candidates.append(records[index].decode("utf-8", errors="surrogateescape").replace("\\", "/"))
            index += 1
        for candidate in candidates:
            if prefix and candidate.startswith(prefix):
                candidate = candidate[len(prefix) :]
            if candidate in allowed:
                return True
    return False


def write_source_archive(project: Path, output: Path) -> Path:
    root = _require_project(project)
    destination = output.resolve()
    if destination.exists():
        raise ValueError("独立源码压缩包输出已存在")
    destination.parent.mkdir(parents=True, exist_ok=True)
    archive_root = "research_pipeline-source"
    with ZipFile(destination, "x", compression=ZIP_DEFLATED) as archive:
        for relative in source_archive_paths(root):
            archive.write(root / relative, f"{archive_root}/{relative}")
    return destination


def verify_source_archive(project: Path, archive_path: Path) -> dict[str, str]:
    root = _require_project(project)
    expected = file_digests(root, source_archive_paths(root))
    with ZipFile(archive_path) as archive:
        actual = {}
        for item in archive.infolist():
            if item.is_dir():
                continue
            path = PurePosixPath(item.filename)
            if len(path.parts) < 2 or path.parts[0] != "research_pipeline-source":
                raise ValueError(f"独立源码压缩包根目录无效: {item.filename}")
            relative = PurePosixPath(*path.parts[1:]).as_posix()
            _validate_relative(relative)
            actual[relative] = hashlib.sha256(archive.read(item)).hexdigest()
    if actual != expected:
        raise ValueError("独立源码压缩包与 allowlist 不一致")
    return actual


def verify_sdist_inventory(project: Path, sdist: Path) -> dict[str, str]:
    root = _require_project(project)
    expected = file_digests(root, core_release_paths(root))
    metadata = {
        "PKG-INFO",
        "setup.cfg",
        "src/quantwitness.egg-info/PKG-INFO",
        "src/quantwitness.egg-info/SOURCES.txt",
        "src/quantwitness.egg-info/dependency_links.txt",
        "src/quantwitness.egg-info/entry_points.txt",
        "src/quantwitness.egg-info/requires.txt",
        "src/quantwitness.egg-info/top_level.txt",
    }
    actual: dict[str, str] = {}
    with tarfile.open(sdist, "r:gz") as archive:
        for item in archive.getmembers():
            if not item.isfile():
                continue
            path = PurePosixPath(item.name)
            if len(path.parts) < 2:
                raise ValueError(f"sdist 根目录无效: {item.name}")
            relative = PurePosixPath(*path.parts[1:]).as_posix()
            if relative in metadata:
                continue
            _validate_relative(relative)
            handle = archive.extractfile(item)
            if handle is None:
                raise ValueError(f"sdist 文件无法读取: {item.name}")
            actual[relative] = hashlib.sha256(handle.read()).hexdigest()
    if actual != expected:
        missing = sorted(expected.keys() - actual.keys())
        extra = sorted(actual.keys() - expected.keys())
        changed = sorted(key for key in expected.keys() & actual.keys() if expected[key] != actual[key])
        raise ValueError(f"sdist 与 allowlist 不一致: missing={missing[:5]}, extra={extra[:5]}, changed={changed[:5]}")
    return actual


__all__ = [
    "BUILD_SUPPORT_FILES",
    "CORE_ROOT_FILES",
    "CORE_DOC_FILES",
    "LEAN_INSTALL_FILES",
    "PUBLIC_DOC_FILES",
    "PUBLIC_EXAMPLE_PROJECTS",
    "PUBLIC_INTEGRATION_FILES",
    "UNIT_CORE_TEST_FILES",
    "allowlisted_source_dirty",
    "build_input_paths",
    "copy_paths",
    "core_release_paths",
    "file_digests",
    "package_file_paths",
    "public_source_paths",
    "reject_release_package_path",
    "source_archive_paths",
    "verify_sdist_inventory",
    "verify_source_archive",
    "write_source_archive",
]
