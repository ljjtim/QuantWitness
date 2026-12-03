from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone

import pytest

from research_pipeline.platform import BuildManifest
from research_pipeline.runtime import (
    ArtifactRef,
    AuditEnvironmentManifest,
    CacheCompatibilityMode,
    CacheCompatibilityProfile,
    CheckpointPolicy,
    DeterminismContext,
    ExecutionIdentity,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeIntegrityError,
)
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest


def _node() -> NodeSpec:
    return NodeSpec(
        "identity",
        "runtime.fixture.identity.v1",
        (),
        (("result", "runtime.fixture.v1"),),
        ResourceBudget(1024, 1, 1024, 10),
        RetryPolicy(1, ()),
        CheckpointPolicy.REQUIRED,
        PartitionSpec(False),
    )


def _audit(
    *,
    build: str = "a",
    numpy: str = "b",
    pandas: str = "c",
    environment: dict[str, str] | None = None,
) -> AuditEnvironmentManifest:
    return AuditEnvironmentManifest.capture(
        build_artifact_digest=build * 64,
        dependency_distribution_digests={"numpy": numpy * 64, "pandas": pandas * 64},
        allowed_environment_names=("OMP_NUM_THREADS", "RESEARCH_TOKEN"),
        environment=environment or {"OMP_NUM_THREADS": "1", "RESEARCH_TOKEN": "secret-value"},
    )


def _identity(
    audit: AuditEnvironmentManifest,
    profile: CacheCompatibilityProfile,
) -> ExecutionIdentity:
    return ExecutionIdentity.build(
        node=_node(),
        inputs=(ArtifactRef("input", "fixture.v1", "key", "content"),),
        context=DeterminismContext(7, datetime(2026, 7, 18, tzinfo=timezone.utc)),
        policy_payload={"mode": "stable"},
        audit_manifest=audit,
        cache_profile=profile,
        operator_definition_digest="d" * 64,
    )


def test_audit_manifest_redacts_values_and_ignores_undeclared_environment() -> None:
    first = _audit(environment={
        "OMP_NUM_THREADS": "1",
        "RESEARCH_TOKEN": "secret-value",
        "UNRELATED": "first",
    })
    second = _audit(environment={
        "OMP_NUM_THREADS": "1",
        "RESEARCH_TOKEN": "secret-value",
        "UNRELATED": "changed",
    })
    payload = str(first.to_dict())
    assert "secret-value" not in payload
    assert "UNRELATED" not in payload
    assert set(first.environment_input_digests) == {"OMP_NUM_THREADS", "RESEARCH_TOKEN"}
    assert first.manifest_digest == second.manifest_digest
    assert AuditEnvironmentManifest.from_dict(first.to_dict()) == first
    with pytest.raises(RuntimeIntegrityError, match="schema"):
        AuditEnvironmentManifest.from_dict({**first.to_dict(), "unexpected": True})


def test_audit_manifest_consumes_build_manifest_bytes_identity() -> None:
    manifest = BuildManifest.build(
        source_commit="1" * 40,
        source_dirty=False,
        source_tree_digest="2" * 64,
        build_toolchain={"build": "1.0"},
        input_digests={"pyproject.toml": "3" * 64},
        wheel_digest="4" * 64,
        sdist_digest="5" * 64,
        dependency_distribution_digests={"numpy==2.2.6": "6" * 64},
    )
    audit = AuditEnvironmentManifest.from_build_manifest(manifest)
    assert audit.build_manifest_digest == manifest.manifest_hash
    assert audit.build_artifact_digest == manifest.wheel_digest
    assert audit.dependency_distribution_digests == manifest.dependency_distribution_digests


def test_byte_exact_profile_invalidates_on_build_dependency_and_implementation() -> None:
    base = _audit()
    profile = CacheCompatibilityProfile.from_audit(
        base,
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="e" * 64,
        cache_environment_names=("OMP_NUM_THREADS",),
    )
    build_changed = CacheCompatibilityProfile.from_audit(
        _audit(build="9"),
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="e" * 64,
        cache_environment_names=("OMP_NUM_THREADS",),
    )
    dependency_changed = CacheCompatibilityProfile.from_audit(
        _audit(pandas="8"),
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="e" * 64,
        cache_environment_names=("OMP_NUM_THREADS",),
    )
    implementation_changed = CacheCompatibilityProfile.from_audit(
        base,
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="7" * 64,
        cache_environment_names=("OMP_NUM_THREADS",),
    )
    patch_version_changed = CacheCompatibilityProfile.from_audit(
        replace(base, python_version=(base.python_version[0], base.python_version[1], 99)),
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="e" * 64,
        cache_environment_names=("OMP_NUM_THREADS",),
    )
    assert len({
        profile.profile_digest,
        build_changed.profile_digest,
        dependency_changed.profile_digest,
        implementation_changed.profile_digest,
        patch_version_changed.profile_digest,
    }) == 5
    assert CacheCompatibilityProfile.from_dict(profile.to_dict()) == profile


def test_numerical_profile_reuses_nonbackend_build_but_rejects_backend_change() -> None:
    first_audit = _audit(build="a", pandas="c")
    nonbackend_changed_audit = _audit(build="9", pandas="8")
    backend_changed_audit = _audit(build="9", numpy="7", pandas="8")

    def profile(audit: AuditEnvironmentManifest) -> CacheCompatibilityProfile:
        return CacheCompatibilityProfile.from_audit(
            audit,
            mode=CacheCompatibilityMode.NUMERICAL,
            implementation_digest="e" * 64,
            numerical_backend_names=("numpy",),
            cache_environment_names=("OMP_NUM_THREADS",),
        )

    first = _identity(first_audit, profile(first_audit))
    compatible = _identity(nonbackend_changed_audit, profile(nonbackend_changed_audit))
    backend_changed = _identity(backend_changed_audit, profile(backend_changed_audit))
    assert first.identity_digest != compatible.identity_digest
    assert first.node_execution_id == compatible.node_execution_id
    assert first.node_execution_id != backend_changed.node_execution_id
    assert ExecutionIdentity.from_dict(first.to_dict()) == first


def test_profile_rejects_untracked_backend_or_environment() -> None:
    audit = _audit()
    with pytest.raises(RuntimeIntegrityError, match="数值后端"):
        CacheCompatibilityProfile.from_audit(
            audit,
            mode=CacheCompatibilityMode.NUMERICAL,
            implementation_digest="e" * 64,
            numerical_backend_names=("missing",),
        )
    with pytest.raises(RuntimeIntegrityError, match="缓存环境变量"):
        CacheCompatibilityProfile.from_audit(
            audit,
            mode=CacheCompatibilityMode.BYTE_EXACT,
            implementation_digest="e" * 64,
            cache_environment_names=("UNTRACKED",),
        )


def test_mainline_operator_definitions_declare_both_compatibility_modes() -> None:
    modes = {item.cache_compatibility_mode for item in build_mainline_operator_manifest().definitions}
    assert modes == {"byte_exact", "numerical"}
