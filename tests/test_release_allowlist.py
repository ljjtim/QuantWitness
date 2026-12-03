from __future__ import annotations

import json
import os
from pathlib import Path
import posixpath
import re
import shutil
import subprocess
import sys
import tarfile
from zipfile import ZipFile
import xml.etree.ElementTree as ET

import pytest


ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
if str(TOOLS) not in sys.path:
    sys.path.insert(0, str(TOOLS))

from release_allowlist import (  # noqa: E402
    CORE_DOC_FILES,
    LEAN_INSTALL_FILES,
    UNIT_CORE_TEST_FILES,
    allowlisted_source_dirty,
    build_input_paths,
    core_release_paths,
    package_file_paths,
    public_source_paths,
    source_archive_paths,
    verify_sdist_inventory,
    verify_source_archive,
)
from wheel_source_inventory import verify_wheel_source_inventory  # noqa: E402


pytestmark = pytest.mark.distribution


def test_release_allowlist_excludes_private_catalog_resources() -> None:
    package_paths = package_file_paths(ROOT)
    lock_paths = [
        path
        for path in package_paths
        if path.startswith("src/research_pipeline/catalog/default_lock/")
    ]
    definition_paths = [
        path
        for path in package_paths
        if path.startswith("src/research_pipeline/catalog/definitions/")
    ]
    assert lock_paths == []
    assert definition_paths == []
    inventory_prefix = "src/research_pipeline/platform/minute_capabilities/"
    assert inventory_prefix + "minute_inventory.v3.json" not in package_paths
    assert inventory_prefix + "minute_inventory.v3.public.json" in package_paths
    assert not any("__pycache__" in path or path.endswith(".pyc") for path in package_paths)
    assert not any(path.startswith("release/") for path in core_release_paths(ROOT))
    assert "LICENSE" in core_release_paths(ROOT)
    rule_prefix = "src/research_pipeline/domain/rule_snapshots/"
    assert {path for path in package_paths if path.startswith(rule_prefix)} == {
        rule_prefix + "minute_reference_rules.v6.json",
    }


def test_release_resources_include_only_current_versions(tmp_path: Path) -> None:
    resource_groups = {
        "domain/session_policies": {"minute_reference_sessions.v6.json"},
        "domain/rule_snapshots": {"minute_reference_rules.v6.json"},
        "platform/minute_capabilities": {"minute_capability_manifest.v3.json", "minute_inventory.v3.public.json"},
    }
    paths = set(package_file_paths(ROOT))
    for directory, names in resource_groups.items():
        prefix = f"src/research_pipeline/{directory}/"
        assert {path for path in paths if path.startswith(prefix)} == {prefix + name for name in names}

    project = tmp_path / "project"
    (project / "src/factor_contracts").mkdir(parents=True)
    (project / "pyproject.toml").write_text("", encoding="utf-8")
    for directory, names in resource_groups.items():
        target = project / "src/research_pipeline" / directory
        target.mkdir(parents=True)
        for name in names | {"retired.v1.json"}:
            (target / name).write_text("{}", encoding="utf-8")
    assert set(package_file_paths(project)) == {
        f"src/research_pipeline/{directory}/{name}"
        for directory, names in resource_groups.items() for name in names
    }


def test_public_source_allowlist_reuses_package_inventory_and_excludes_internal_trees() -> None:
    paths = set(public_source_paths(ROOT))
    assert set(package_file_paths(ROOT)) <= paths
    assert {
        "LICENSE",
        "CONTRIBUTING.md",
        "SECURITY.md",
        ".github/CODEOWNERS.template",
        ".github/workflows/ci.yml",
        "tools/public_source_inventory.py",
        "tests/test_release_metadata_ssot.py",
        "tests/archived_observation_support.py",
        "tools/build_release_artifacts.py",
        "tools/capability_containment_gate.py",
        "tools/capability_release_evidence.py",
        "tools/gate_ia_protocol.json",
        "tools/release_envelope.py",
        "tools/release_metadata.py",
    } <= paths
    assert not any(
        path.startswith((
            "replacement_acceptance/",
            "research_packages/",
            "retirement_migration/",
        ))
        for path in paths
    )



@pytest.mark.parametrize("inventory", (core_release_paths, source_archive_paths, public_source_paths))
def test_release_document_links_are_in_inventory(inventory) -> None:
    paths = set(inventory(ROOT))
    _assert_document_links_are_in_inventory(paths, {
        relative: (ROOT / relative).read_text(encoding="utf-8")
        for relative in paths if relative.endswith(".md")
    })


def test_sdist_manifest_includes_only_allowlisted_documentation() -> None:
    from setuptools._distutils.filelist import FileList

    files = FileList()
    files.allfiles = [os.path.normpath(path) for path in (*CORE_DOC_FILES,
        "docs/internal-study.md",
        "docs/archive/retired-study.md",
        "release/remediation-baseline/README.md",
        "release/unrelated-review.md",
        "project_extensions/private/operator.py",
        "examples/private/synthetic.py",
    )]
    for line in (ROOT / "MANIFEST.in").read_text(encoding="utf-8").splitlines():
        if line.strip():
            files.process_template_line(line)
    assert {Path(path).as_posix() for path in files.files} == set(CORE_DOC_FILES)


@pytest.mark.parametrize("inventory", (core_release_paths, public_source_paths))
def test_lean_distribution_contains_project_compile_closure(inventory) -> None:
    paths = set(inventory(ROOT))
    assert "integrations/lean/sync_installation.py" in paths
    pending = ["integrations/lean/engine/QuantWitnessLeanHost.csproj"]
    visited = set()
    while pending:
        relative = pending.pop()
        if relative in visited:
            continue
        visited.add(relative)
        assert relative in paths, f"缺少 LEAN 工程: {relative}"
        project = ET.parse(ROOT / relative)
        for element in project.iter():
            if element.tag not in {"Compile", "ProjectReference"}:
                continue
            target = posixpath.normpath(posixpath.join(
                posixpath.dirname(relative), element.attrib["Include"].replace("\\", "/"),
            ))
            assert target in paths, f"{relative} 引用了未分发文件: {target}"
            if element.tag == "ProjectReference":
                pending.append(target)
    assert len(visited) == 4
    assert set(LEAN_INSTALL_FILES) <= paths


def test_standard_build_excludes_private_catalog(tmp_path: Path) -> None:
    from release_allowlist import copy_paths

    project = tmp_path / "project"
    copy_paths(ROOT, project, core_release_paths(ROOT))
    private_files = (
        "src/research_pipeline/catalog/definitions/private.yaml",
        "src/research_pipeline/catalog/default_lock/CURRENT",
        "src/research_pipeline/catalog/default_lock/private/catalog.lock.json",
    )
    for relative in private_files:
        path = project / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("private\n", encoding="utf-8")
    output = tmp_path / "dist"
    completed = subprocess.run(
        [sys.executable, "-m", "build", "--no-isolation", "--wheel", "--sdist",
         "--outdir", str(output), str(project)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    wheel, = output.glob("*.whl")
    sdist, = output.glob("*.tar.gz")
    with ZipFile(wheel) as archive:
        wheel_names = archive.namelist()
    with tarfile.open(sdist) as archive:
        sdist_names = archive.getnames()
    for names in (wheel_names, sdist_names):
        assert not any("catalog/definitions/" in name or "catalog/default_lock/" in name
                       for name in names)
        assert any(name.endswith("research_pipeline/catalog/__init__.py") for name in names)
        runtime_files = (
            "lean/__init__.py", "lean/market_io.py", "lean/native_data.py",
            "lean/inputs.py", "lean/execution.py", "lean_financial_day.py", "lean_native_direct.py",
        )
        for path in runtime_files:
            assert any(name.endswith(f"research_pipeline/runtime/{path}") for name in names)
        assert any(name.endswith("research_pipeline/lean_data.py") for name in names)
        assert not any(name.endswith("research_pipeline/runtime/lean_day_stream.py") for name in names)
    assert any(name.endswith("integrations/lean/engine/parquet-direct/FrozenFinancialDayStore.cs") for name in sdist_names)
    assert any(name.endswith("integrations/lean/sync_installation.py") for name in sdist_names)


def test_core_release_recursively_includes_quickstart_resources(tmp_path: Path) -> None:
    from release_allowlist import copy_paths

    project = tmp_path / "project"
    copy_paths(ROOT, project, core_release_paths(ROOT))
    examples = project / "examples/lean_quickstart"
    resources = ("README.md", "prepare.py", "package/spec/research.yaml")
    for relative in resources:
        path = examples / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")
    for relative in ("__pycache__/prepare.pyc", "market.parquet"):
        path = examples / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"")
    paths = set(core_release_paths(project))
    assert {f"examples/lean_quickstart/{path}" for path in resources} <= paths
    assert "examples/lean_quickstart/__pycache__/prepare.pyc" not in paths
    assert "examples/lean_quickstart/market.parquet" not in paths


def test_sdist_manifest_preserves_lean_install_resources_and_quickstart() -> None:
    from setuptools._distutils.filelist import FileList

    examples = {
        "examples/lean_quickstart/README.md",
        "examples/lean_quickstart/prepare.py",
        "examples/lean_quickstart/package/spec/research.yaml",
    }
    excluded = {
        "integrations/lean/engine/bin/host.dll",
        "integrations/lean/engine/obj/project.assets.json",
        "integrations/lean/cache/download.zip",
        "integrations/lean/market.parquet",
        "examples/lean_quickstart/__pycache__/prepare.pyc",
        "examples/lean_quickstart/market.parquet",
    }
    files = FileList()
    files.allfiles = [os.path.normpath(path) for path in
                      set(LEAN_INSTALL_FILES) | examples | excluded]
    for line in (ROOT / "MANIFEST.in").read_text(encoding="utf-8").splitlines():
        if line.strip():
            files.process_template_line(line)
    assert {Path(path).as_posix() for path in files.files} == set(LEAN_INSTALL_FILES) | examples


def test_release_package_excludes_retired_project_helpers_and_test_fixtures() -> None:
    package_paths = set(package_file_paths(ROOT))
    retired_helpers = {
        "src/research_pipeline/application/cn_stock_source_fields.py",
        "src/research_pipeline/application/grid_source_fields.py",
        "src/research_pipeline/platform/panel_source_contracts.py",
        "src/research_pipeline/data_plane/panel_source.py",
        "src/research_pipeline/tests/validity_facts_support.py",
    }
    assert package_paths.isdisjoint(retired_helpers)


def test_build_inputs_use_static_support_files_not_historical_release_tree() -> None:
    paths = build_input_paths(ROOT, ROOT / "release/dependency-distributions.json")
    assert "release/dependency-distributions.json" in paths
    assert not any(path.startswith("release/minute-") for path in paths)
    assert not any("frozen-identities" in path for path in paths)
    assert set(UNIT_CORE_TEST_FILES) <= set(source_archive_paths(ROOT))
    assert "tests/validity_facts_support.py" not in source_archive_paths(ROOT)


@pytest.mark.parametrize(
    "relative",
    (
        "project_extensions/example/operator.py",
        "research_packages/project_a/spec.py",
        "retirement_migration/old_entry.py",
        "extensions/framework_binding.py",
        "platform/random_stability_contracts.py",
        "evidence/ff3_oracle.py",
        "evidence/risk_model_oracle.py",
    ),
)
def test_release_inventory_rejects_project_and_retired_package_paths(
    tmp_path: Path,
    relative: str,
) -> None:
    project = tmp_path / "project"
    package = project / "src/research_pipeline"
    shared = project / "src/factor_contracts"
    lock = package / "catalog/default_lock/current-lock"
    target = package / relative
    target.parent.mkdir(parents=True)
    shared.mkdir(parents=True)
    lock.mkdir(parents=True)
    (project / "pyproject.toml").write_text("[build-system]\n", encoding="utf-8")
    (package / "__init__.py").write_text("", encoding="utf-8")
    (shared / "__init__.py").write_text("", encoding="utf-8")
    (package / "catalog/default_lock/CURRENT").write_text(
        "current-lock\n", encoding="utf-8"
    )
    (lock / "catalog.lock.json").write_text("{}\n", encoding="utf-8")
    target.write_text("VALUE = 1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="项目或退休目录|已退休专用模块"):
        package_file_paths(project)


def test_matching_source_and_wheel_still_reject_project_package(tmp_path: Path) -> None:
    project = tmp_path / "project"
    package = project / "src/research_pipeline"
    shared = project / "src/factor_contracts"
    lock = package / "catalog/default_lock/current-lock"
    project_source = package / "project_extensions/example/operator.py"
    project_source.parent.mkdir(parents=True)
    shared.mkdir(parents=True)
    lock.mkdir(parents=True)
    (project / "pyproject.toml").write_text("[build-system]\n", encoding="utf-8")
    (package / "__init__.py").write_text("", encoding="utf-8")
    (shared / "__init__.py").write_text("", encoding="utf-8")
    (package / "catalog/default_lock/CURRENT").write_text(
        "current-lock\n", encoding="utf-8"
    )
    (lock / "catalog.lock.json").write_text("{}\n", encoding="utf-8")
    project_source.write_text("VALUE = 1\n", encoding="utf-8")
    wheel = tmp_path / "research_pipeline-1.0.0-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr(
            "research_pipeline/project_extensions/example/operator.py",
            "VALUE = 1\n",
        )
        archive.writestr("research_pipeline-1.0.0.dist-info/METADATA", "")
        archive.writestr("research_pipeline-1.0.0.dist-info/WHEEL", "")
        archive.writestr("research_pipeline-1.0.0.dist-info/RECORD", "")

    with pytest.raises(ValueError, match="项目或退休目录"):
        verify_wheel_source_inventory(project=project, wheel=wheel)


@pytest.mark.parametrize(
    "forbidden_path",
    (
        "research_pipeline/project_extensions/example/operator.py",
        "research_pipeline/simulation/block_runner.py",
    ),
)
def test_wheel_inventory_rejects_forbidden_path_after_clean_source_scan(
    tmp_path: Path, forbidden_path: str,
) -> None:
    project = tmp_path / "project"
    package = project / "src/research_pipeline"
    shared = project / "src/factor_contracts"
    lock = package / "catalog/default_lock/current-lock"
    lock.mkdir(parents=True)
    shared.mkdir(parents=True)
    (project / "pyproject.toml").write_text("[build-system]\n", encoding="utf-8")
    (package / "__init__.py").write_text("", encoding="utf-8")
    (shared / "__init__.py").write_text("", encoding="utf-8")
    (package / "catalog/default_lock/CURRENT").write_text(
        "current-lock\n", encoding="utf-8"
    )
    (lock / "catalog.lock.json").write_text("{}\n", encoding="utf-8")
    wheel = tmp_path / "research_pipeline-1.0.0-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr(forbidden_path, "VALUE = 1\n")
        archive.writestr("research_pipeline-1.0.0.dist-info/METADATA", "")
        archive.writestr("research_pipeline-1.0.0.dist-info/WHEEL", "")
        archive.writestr("research_pipeline-1.0.0.dist-info/RECORD", "")

    with pytest.raises(ValueError, match="项目或退休目录|已退休专用模块"):
        verify_wheel_source_inventory(project=project, wheel=wheel)


@pytest.mark.parametrize("with_private_catalog", [False, True])
def test_source_dirty_detects_deleted_tracked_package_file(
    tmp_path: Path, with_private_catalog: bool,
) -> None:
    project = tmp_path / "project"
    package = project / "src/research_pipeline"
    shared_package = project / "src/factor_contracts"
    lock = package / "catalog/default_lock/current-lock"
    package.mkdir(parents=True)
    shared_package.mkdir(parents=True)
    (project / "pyproject.toml").write_text("[build-system]\n", encoding="utf-8")
    (package / "__init__.py").write_text("", encoding="utf-8")
    (shared_package / "__init__.py").write_text("", encoding="utf-8")
    deleted = package / "deleted_module.py"
    deleted.write_text("VALUE = 1\n", encoding="utf-8")
    if with_private_catalog:
        lock.mkdir(parents=True)
        (package / "catalog/default_lock/CURRENT").write_text(
            "current-lock\n", encoding="utf-8",
        )
        (lock / "catalog.lock.json").write_text("{}\n", encoding="utf-8")
    subprocess.run(["git", "init", "-q"], cwd=project, check=True)
    subprocess.run(
        ["git", "config", "user.email", "release-test@example.invalid"],
        cwd=project,
        check=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Release Test"],
        cwd=project,
        check=True,
    )
    subprocess.run(["git", "add", "."], cwd=project, check=True)
    subprocess.run(["git", "commit", "-qm", "initial"], cwd=project, check=True)

    allowed = package_file_paths(project)
    assert not allowlisted_source_dirty(project, allowed)
    deleted.unlink()
    assert allowlisted_source_dirty(project, package_file_paths(project))


def test_three_release_artifacts_share_allowlist_and_run_outside_repository(
    tmp_path: Path,
) -> None:
    artifacts = tmp_path / "artifacts"
    completed = subprocess.run(
        [
            os.environ.get("RP_RELEASE_BUILD_PYTHON", sys.executable),
            str(ROOT / "tools/build_release_artifacts.py"),
            "--project",
            str(ROOT),
            "--output",
            str(artifacts),
        ],
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    wheel = Path(payload["wheel"])
    sdist = Path(payload["sdist"])
    source_archive = Path(payload["source_archive"])
    assert payload["status"] == "pass"
    assert set(artifacts.iterdir()) == {wheel, sdist, source_archive}
    verify_wheel_source_inventory(project=ROOT, wheel=wheel)
    verify_sdist_inventory(ROOT, sdist)
    verify_source_archive(ROOT, source_archive)

    with ZipFile(wheel) as archive:
        names = tuple(item.filename for item in archive.infolist() if not item.is_dir())
        wheel_metadata_name = next(name for name in names if name.endswith(".dist-info/METADATA"))
        wheel_metadata = archive.read(wheel_metadata_name).decode("utf-8")
    assert not any("catalog/default_lock/" in name for name in names)
    assert not any("catalog/definitions/" in name for name in names)
    assert not {
        "research_pipeline/cli/capability_containment.py",
        "research_pipeline/cli/operator_promotion.py",
        "research_pipeline/gate_ia_protocol.json",
        "research_pipeline/operations/ai_gate.py",
        "research_pipeline/operations/capability_containment.py",
        "research_pipeline/operations/documentation.py",
        "research_pipeline/operations/framework_boundary.py",
        "research_pipeline/operations/observability.py",
        "research_pipeline/platform/release_envelope.py",
    }.intersection(names)
    assert not any(
        "__pycache__" in name or name.endswith(".pyc") or "/dist/" in name
        for name in names
    )
    _assert_artifact_has_apache_license(names, wheel_metadata)
    with tarfile.open(sdist, "r:gz") as archive:
        sdist_members = tuple(item for item in archive.getmembers() if item.isfile())
        sdist_names = tuple(item.name for item in sdist_members)
        sdist_documents = {}
        for item in sdist_members:
            if item.name.endswith(".md"):
                handle = archive.extractfile(item)
                assert handle is not None
                sdist_documents[item.name.split("/", 1)[1]] = handle.read().decode("utf-8")
        _assert_document_links_are_in_inventory(
            {name.split("/", 1)[1] for name in sdist_names}, sdist_documents,
        )
        package_info = next(
            item for item in archive.getmembers()
            if item.isfile() and item.name.endswith("/PKG-INFO")
            and "/src/quantwitness.egg-info/" not in item.name
        )
        package_info_handle = archive.extractfile(package_info)
        assert package_info_handle is not None
        sdist_metadata = package_info_handle.read().decode("utf-8")
    assert any(name.endswith("/PKG-INFO") for name in sdist_names)
    assert any(
        name.endswith("/src/quantwitness.egg-info/PKG-INFO")
        for name in sdist_names
    )
    assert not any("__pycache__" in name or name.endswith(".pyc") for name in sdist_names)
    _assert_artifact_has_apache_license(sdist_names, sdist_metadata)

    with ZipFile(source_archive) as archive:
        source_names = tuple(
            item.filename for item in archive.infolist() if not item.is_dir()
        )
        _assert_document_links_are_in_inventory(
            {name.split("/", 1)[1] for name in source_names}, {
                name.split("/", 1)[1]: archive.read(name).decode("utf-8")
                for name in source_names if name.endswith(".md")
            },
        )
    _assert_artifact_has_apache_license(source_names, "")

    outside = tmp_path / "outside"
    outside.mkdir()
    for label, artifact in (("wheel", wheel), ("sdist", sdist)):
        install = tmp_path / f"install-{label}"
        command = [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-cache-dir",
            "--no-build-isolation",
            "--no-index",
            "--no-deps",
            "--target",
            str(install),
            str(artifact),
        ]
        installed = subprocess.run(
            command,
            cwd=outside,
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        assert installed.returncode == 0, installed.stderr
        _run_distribution_smoke(outside, install)
        _run_factor_producer_shared_contract_smoke(outside, install)

    extracted = tmp_path / "source"
    shutil.unpack_archive(source_archive, extracted)
    source_root = extracted / "research_pipeline-source"
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(source_root / "src")
    smoke = subprocess.run(
        [sys.executable, "-m", "research_pipeline", "--help"],
        cwd=outside,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert smoke.returncode == 0, smoke.stderr
    _run_distribution_smoke(outside, source_root / "src")
    _run_factor_producer_shared_contract_smoke(outside, source_root / "src")
    tested = subprocess.run(
        [sys.executable, "-m", "pytest", "-q"],
        cwd=source_root,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert tested.returncode == 0, tested.stdout + tested.stderr


def _run_distribution_smoke(outside: Path, install: Path) -> None:
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(install)
    environment["PYTHONUTF8"] = "1"
    code = (
        "from research_pipeline.catalog import CompiledCatalog;"
        "from factor_contracts import FactorReadLease;"
        "import research_pipeline;"
        "from importlib.resources import files;"
        "from research_pipeline.platform.minute_reference import "
        "load_minute_capability_manifest, load_published_minute_capability_manifest;"
        "resource = files('research_pipeline.platform').joinpath('minute_capabilities');"
        "assert not resource.joinpath('minute_inventory.v3.json').is_file();"
        "manifest = load_minute_capability_manifest();"
        "assert manifest.revision == 3;"
        "assert load_published_minute_capability_manifest(manifest.manifest_hash) == manifest;"
        "print(CompiledCatalog.__name__, FactorReadLease.__module__)"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=outside,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert completed.returncode == 0, completed.stderr
    catalog_name, module_name = completed.stdout.strip().split()
    assert catalog_name == "CompiledCatalog"
    assert module_name == "factor_contracts.locks"


def _run_factor_producer_shared_contract_smoke(outside: Path, install: Path) -> None:
    producer_root = ROOT.parent
    environment = dict(os.environ)
    environment["PYTHONPATH"] = os.pathsep.join((str(install), str(producer_root)))
    environment["PYTHONUTF8"] = "1"
    code = (
        "from factor_contracts import FactorReadLease, factor_catalog_hash;"
        "from factor_calc.publisher import FactorReadLease as ProducerReadLease;"
        "from factor_calc.recipe_catalog import factor_recipe_catalog_hash_for;"
        "assert ProducerReadLease is FactorReadLease;"
        "assert factor_recipe_catalog_hash_for([], []) == factor_catalog_hash([], []);"
        "print('shared-contract-pass')"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=outside,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip() == "shared-contract-pass"


def _assert_document_links_are_in_inventory(
    paths: set[str], documents: dict[str, str],
) -> None:
    assert set(CORE_DOC_FILES) <= paths
    for relative, text in sorted(documents.items()):
        for target in re.findall(r"\]\(([^)]+)\)", text):
            if "://" in target or target.startswith(("#", "mailto:")):
                continue
            linked = posixpath.normpath(posixpath.join(
                posixpath.dirname(relative), target.split("#", 1)[0],
            ))
            assert linked in paths, f"{relative} 引用了未分发文件: {linked}"


def _assert_artifact_has_apache_license(
    names: tuple[str, ...],
    metadata: str,
) -> None:
    conventional_names = {"license", "license.txt", "copying", "notice"}
    assert any(Path(name).name.lower() in conventional_names for name in names)
    metadata_lines = tuple(line.strip() for line in metadata.splitlines())
    if metadata_lines:
        assert any(
            line in {"License: Apache-2.0", "License-Expression: Apache-2.0"}
            or line.startswith("License-File:")
            for line in metadata_lines
        )
