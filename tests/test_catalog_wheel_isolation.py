from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


pytestmark = pytest.mark.distribution


@pytest.mark.skipif(
    importlib.util.find_spec("build") is None or importlib.util.find_spec("wheel") is None,
    reason="缺少离线 build/wheel 工具",
)
def test_wheel_uses_explicit_catalog_and_loads_public_resources_outside_repository(
    tmp_path: Path,
) -> None:
    project = Path(__file__).parents[1]
    source = tmp_path / "source"
    source.mkdir()
    shutil.copy2(project / "pyproject.toml", source / "pyproject.toml")
    shutil.copy2(project / "README.md", source / "README.md")
    for filename in ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES.md"):
        shutil.copy2(project / filename, source / filename)
    shutil.copytree(project / "licenses", source / "licenses")
    shutil.copytree(project / "src", source / "src")
    wheel_dir = tmp_path / "wheel"
    install_dir = tmp_path / "install"
    outside = tmp_path / "outside"
    wheel_dir.mkdir()
    outside.mkdir()

    subprocess.run(
        [
            sys.executable,
            "-m",
            "build",
            "--no-isolation",
            "--wheel",
            "--outdir",
            str(wheel_dir),
        ],
        cwd=source,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    wheel = next(wheel_dir.glob("*.whl"))
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-deps",
            "--no-compile",
            "--target",
            str(install_dir),
            str(wheel),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(install_dir)
    environment["PYTHONUTF8"] = "1"
    installed_lock = install_dir / "research_pipeline" / "catalog" / "default_lock"
    assert not installed_lock.exists()
    assert not (install_dir / "research_pipeline/catalog/definitions").exists()
    from examples.turnover_factor.inputs import prepare_inputs

    fixture = tmp_path / "caller-inputs"
    fixture.mkdir()
    prepare_inputs(fixture)
    caller_lock = fixture / "catalog"
    source_environment = dict(os.environ)
    source_environment["PYTHONPATH"] = str(source / "src")
    source_environment["PYTHONUTF8"] = "1"
    source_capabilities = subprocess.run(
        [sys.executable, "-m", "research_pipeline", "capabilities", "--format", "json"],
        cwd=source,
        env=source_environment,
        check=True,
        capture_output=True,
    ).stdout
    installed_capabilities = subprocess.run(
        [sys.executable, "-m", "research_pipeline", "capabilities", "--format", "json"],
        cwd=outside,
        env=environment,
        check=True,
        capture_output=True,
    ).stdout
    assert installed_capabilities == source_capabilities

    discovered = subprocess.run(
        [
            sys.executable,
            "-m",
            "research_pipeline",
            "catalog",
            "dataset",
            "search",
            "custom synthetic",
            "--catalog-lock",
            str(caller_lock),
            "--format",
            "json",
        ],
        cwd=outside,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=300,
    )
    discovered_payload = json.loads(discovered.stdout)["data"]
    lock_reference = discovered_payload["catalog_context"]["lock_reference"]
    assert Path(lock_reference).is_dir()
    reused = subprocess.run(
        [
            sys.executable,
            "-m",
            "research_pipeline",
            "catalog",
            "field",
            "search",
            "custom close",
            "--catalog-lock",
            lock_reference,
            "--format",
            "json",
        ],
        cwd=outside,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=300,
    )
    reused_payload = json.loads(reused.stdout)["data"]
    assert reused_payload["source_identity"] == discovered_payload["source_identity"]
    assert reused_payload["catalog_context"]["lock_reference"] == lock_reference

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from research_pipeline.catalog import "
                "CompiledCatalog;"
                "from research_pipeline.domain import load_session_policy_bundle, load_minute_rule_snapshot_bundle;"
                "import sys;"
                "print(CompiledCatalog.load(sys.argv[1]).catalog_hash,"
                "load_session_policy_bundle().bundle_hash,"
                "load_minute_rule_snapshot_bundle().bundle_hash)"
            ),
            str(caller_lock),
        ],
        cwd=outside,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )

    catalog_hash, session_bundle_hash, rule_bundle_hash = result.stdout.strip().split()
    assert len(catalog_hash) == 64
    from research_pipeline.domain import load_session_policy_bundle, load_minute_rule_snapshot_bundle

    assert session_bundle_hash == load_session_policy_bundle().bundle_hash
    assert rule_bundle_hash == load_minute_rule_snapshot_bundle().bundle_hash

    shared = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys;"
                "from factor_contracts import FactorReadLease, factor_catalog_hash;"
                "assert 'factor_calc' not in sys.modules;"
                "print(FactorReadLease.__module__, factor_catalog_hash([], []))"
            ),
        ],
        cwd=outside,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert shared.stdout.startswith("factor_contracts.locks ")
