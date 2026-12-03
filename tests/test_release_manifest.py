from __future__ import annotations

import json
from pathlib import Path
import platform
import sys

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10 的测试环境使用兼容实现。
    import tomli as tomllib

import pytest

from research_pipeline.platform import (
    BuildManifest,
    canonical_json,
    load_build_manifest,
    verify_dependency_distribution_lock,
)


ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "release/dependency-distributions.json"


def _manifest() -> BuildManifest:
    return BuildManifest.build(
        source_commit="a" * 40,
        source_dirty=False,
        source_tree_digest="1" * 64,
        build_toolchain={"python": "3.10.0", "build": "1.5.0", "setuptools": "68", "wheel": "0.47"},
        input_digests={"pyproject.toml": "2" * 64, "src/module.py": "3" * 64},
        wheel_digest="4" * 64,
        sdist_digest="5" * 64,
        dependency_distribution_digests={"numpy==1.0": "6" * 64},
    )


def test_build_manifest_roundtrip_and_tamper_rejection(tmp_path: Path) -> None:
    manifest = _manifest()
    path = tmp_path / "build-manifest.json"
    path.write_text(canonical_json(manifest.to_dict()), encoding="utf-8")
    assert load_build_manifest(path) == manifest

    payload = manifest.to_dict()
    payload["wheel_digest"] = "7" * 64
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="BuildManifest hash"):
        load_build_manifest(path)


def test_dependency_lock_binds_platform_abi_version_and_distribution_bytes(tmp_path: Path) -> None:
    from copy import deepcopy
    from research_pipeline.platform.build_manifest import (
        DEPENDENCY_LOCK_VERSION, installed_distribution_digest,
    )

    historical = json.loads(LOCK.read_text(encoding="utf-8"))
    assert set(historical) == {"contract_version", "platform", "python_cache_tag", "distributions"}
    assert historical["contract_version"] == DEPENDENCY_LOCK_VERSION
    assert historical["distributions"]
    assert all(set(item) == {"name", "version", "distribution_digest"} for item in historical["distributions"])
    # 历史发布锁不是当前测试环境的安装约束；用实际小依赖检验同一生产锁验证器。
    name, version, digest = installed_distribution_digest("packaging")
    payload = {
        "contract_version": DEPENDENCY_LOCK_VERSION, "platform": platform.system().lower(),
        "python_cache_tag": sys.implementation.cache_tag,
        "distributions": [{"name": name, "version": version, "distribution_digest": digest}],
    }
    path = tmp_path / "current-lock.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    assert dict(verify_dependency_distribution_lock(path)) == {f"{name}=={version}": digest}
    for field, value, error in (
        ("version", "0.invalid", "版本漂移"),
        ("distribution_digest", "0" * 64, "字节漂移"),
        ("python_cache_tag", "other-abi", "平台/Python ABI"),
    ):
        changed = deepcopy(payload)
        if field == "python_cache_tag":
            changed[field] = value
        else:
            changed["distributions"][0][field] = value
        path.write_text(json.dumps(changed), encoding="utf-8")
        with pytest.raises(ValueError, match=error):
            verify_dependency_distribution_lock(path)


def test_release_baseline_files_are_explicit_and_offline() -> None:
    verifier = (ROOT / "scripts/verify_clean_wheel.ps1").read_text(encoding="utf-8")
    builder = (ROOT / "tools/build_release_manifest.py").read_text(encoding="utf-8")
    binding = (ROOT / "tools/release_evidence_binding.py").read_text(encoding="utf-8")
    assert "--no-index" in verifier
    assert "--no-deps" in verifier
    assert "Invoke-WebRequest" not in verifier
    assert "pip download" not in verifier
    assert "input_digests" in builder
    assert "wheel_digest" in builder
    assert "sdist_digest" in builder
    assert "build_input_digests" in builder
    assert "verify_wheel_source_inventory" in builder
    assert "wheel_source_inventory.py" in verifier
    assert "build_input_paths" in binding
    assert "allowlisted_source_dirty" in binding
    assert "rglob" not in binding
    assert verifier.count('"capabilities", "--format", "json"') == 2
    assert "--release-candidate" in builder
    assert "require_clean_source and source_dirty" in builder
    assert '"release-candidate" not in output.parts' in builder


def test_optional_dependencies_are_non_empty_and_test_extra_covers_release_checks() -> None:
    payload = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert not any(
        requirement.lower().startswith("cryptography")
        for requirement in payload["project"]["dependencies"]
    )
    extras = payload["project"]["optional-dependencies"]
    assert all(requirements for requirements in extras.values())
    assert {"pytest", "build", "wheel"} <= {
        requirement.split(">=", 1)[0]
        for requirement in extras["test"]
    }
    assert any(
        marker.startswith("external_factor:")
        for marker in payload["tool"]["pytest"]["ini_options"]["markers"]
    )
