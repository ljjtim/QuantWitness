from __future__ import annotations

from datetime import datetime, timezone

import pytest
from research_pipeline.runtime.errors import RuntimeIntegrityError

from research_pipeline.runtime import (
    AuditEnvironmentManifest,
    ArtifactRef,
    CacheCompatibilityMode,
    CacheCompatibilityProfile,
    CheckpointPolicy,
    DagSpec,
    DeterminismContext,
    ImplementationRegistry,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeRegistryError,
    ExecutionIdentity,
    ExternalArtifactCommit,
    derive_node_execution_id,
    derive_partition_seed,
    environment_fingerprint,
)


def _node() -> NodeSpec:
    return NodeSpec(
        "identity", "runtime.fixture.identity.v1", (), (("result", "runtime.fixture.v1"),),
        ResourceBudget(1024, 1, 1024, 10), RetryPolicy(1, ()),
        CheckpointPolicy.REQUIRED, PartitionSpec(False),
    )


def test_node_identity_is_order_stable_and_handoff_sensitive() -> None:
    context = DeterminismContext(17, datetime(2026, 7, 13, tzinfo=timezone.utc))
    artifact = ArtifactRef("input", "data-plane-handoff-v1", "abc", "handoff-1")
    digest = "a" * 64
    audit = AuditEnvironmentManifest.capture(
        build_artifact_digest=digest,
        dependency_distribution_digests={"runtime": "b" * 64},
    )
    profile = CacheCompatibilityProfile.from_audit(
        audit,
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="c" * 64,
    )

    from dataclasses import replace
    with pytest.raises(RuntimeIntegrityError, match="版本不受支持"):
        replace(profile, contract_version="research-cache-compatibility-v1")

    def identity(
        policy: dict[str, object],
        *,
        determinism: DeterminismContext = context,
    ) -> ExecutionIdentity:
        return ExecutionIdentity.build(
            node=_node(),
            inputs=(artifact,),
            context=determinism,
            policy_payload=policy,
            audit_manifest=audit,
            cache_profile=profile,
            operator_definition_digest="d" * 64,
        )

    first = derive_node_execution_id(identity({"b": 2, "a": 1}))
    second = derive_node_execution_id(identity({"a": 1, "b": 2}))
    changed = derive_node_execution_id(identity({"a": 1, "b": 3}))
    later_clock = derive_node_execution_id(
        identity(
            {"a": 1, "b": 2},
            determinism=DeterminismContext(
                17,
                datetime(2026, 7, 14, tzinfo=timezone.utc),
            ),
        )
    )
    assert first == second
    assert first != changed
    assert first != later_clock


@pytest.mark.parametrize("changed", [(18, "identity", "p0"), (17, "other", "p0"), (17, "identity", "p1")])
def test_partition_seed_changes_with_each_identity_component(changed):
    baseline = derive_partition_seed(17, "identity", "p0")
    assert baseline != derive_partition_seed(*changed)
    assert derive_partition_seed(17, "identity", "p0") == baseline
    assert 0 <= baseline < 2**64


def test_node_identity_ignores_external_artifact_publish_transaction() -> None:
    context = DeterminismContext(17, datetime(2026, 7, 13, tzinfo=timezone.utc))
    audit = AuditEnvironmentManifest.capture(
        build_artifact_digest="a" * 64,
        dependency_distribution_digests={"runtime": "b" * 64},
    )
    profile = CacheCompatibilityProfile.from_audit(
        audit,
        mode=CacheCompatibilityMode.BYTE_EXACT,
        implementation_digest="c" * 64,
    )

    def external_input(token: str) -> ArtifactRef:
        return ExternalArtifactCommit.build(
            artifact_name="input",
            artifact_type="runtime.fixture.input.v1",
            commit_token=token,
            files={"part.bin": "e" * 64},
            schema_hashes={},
            row_counts={},
        ).artifact_ref

    def node_identity(artifact: ArtifactRef) -> str:
        identity = ExecutionIdentity.build(
            node=_node(),
            inputs=(artifact,),
            context=context,
            policy_payload={"mode": "stable"},
            audit_manifest=audit,
            cache_profile=profile,
            operator_definition_digest="d" * 64,
        )
        return derive_node_execution_id(identity)

    first = external_input("1" * 32)
    second = external_input("2" * 32)
    assert first == second
    assert node_identity(first) == node_identity(second)


def test_registry_is_closed_and_rejects_unknown_implementation() -> None:
    registry = ImplementationRegistry()
    registry.register("runtime.fixture.identity.v1", "code-1", ("runtime.fixture.v1",))
    assert registry.require("runtime.fixture.identity.v1").code_fingerprint == "code-1"
    with pytest.raises(RuntimeRegistryError, match="未注册"):
        registry.require("some.random.module")
    with pytest.raises(RuntimeRegistryError, match="重复"):
        registry.register("runtime.fixture.identity.v1", "code-2", ())


def test_dag_identity_is_stable() -> None:
    dag = DagSpec("fixture", (_node(),), ())
    assert dag.dag_id == DagSpec.from_dict(dag.to_dict()).dag_id


def test_environment_fingerprint_is_unchanged_by_working_directory(tmp_path, monkeypatch) -> None:
    before = environment_fingerprint()
    assert len(before) == 64
    monkeypatch.chdir(tmp_path)
    assert environment_fingerprint() == before


def test_audit_environment_accepts_current_contract_and_rejects_retired_version() -> None:
    audit = AuditEnvironmentManifest.capture(build_artifact_digest="a" * 64)
    payload = audit.to_dict()
    assert AuditEnvironmentManifest.from_dict(payload) == audit
    payload["contract_version"] = "research-audit-environment-v1"
    payload.pop("worker_profile_digest")
    with pytest.raises(RuntimeIntegrityError, match="版本不受支持"):
        AuditEnvironmentManifest.from_dict(payload)


def test_project_worker_adapter_hash_scopes_lean_and_causal_contracts(monkeypatch) -> None:
    from pathlib import Path
    from types import SimpleNamespace
    from research_pipeline.runtime.identity import project_worker_adapter_hash

    plain_manifest = SimpleNamespace(
        lean_algorithm=None,
        operator_spec=SimpleNamespace(
            strategy_roles=(),
            input_ports=(SimpleNamespace(artifact_type="research.feature-set.v1"),),
            output_ports=(SimpleNamespace(artifact_type="research.label.v1"),),
            parameters=(SimpleNamespace(name="window"),),
        ),
    )
    causal_manifest = SimpleNamespace(
        lean_algorithm=None,
        operator_spec=SimpleNamespace(
            strategy_roles=(),
            input_ports=(SimpleNamespace(artifact_type="research.feature-set.v1"),),
            output_ports=(SimpleNamespace(artifact_type="research.label.v1"),),
            parameters=(SimpleNamespace(name="causal_plan"),),
        ),
    )
    lean_manifest = SimpleNamespace(
        lean_algorithm=object(),
        operator_spec=SimpleNamespace(
            strategy_roles=("strategy",),
            input_ports=(),
            output_ports=(),
            parameters=(),
        ),
    )

    before_plain = project_worker_adapter_hash(plain_manifest)
    before_causal = project_worker_adapter_hash(causal_manifest)
    before_lean = project_worker_adapter_hash(lean_manifest)
    assert len({before_plain, before_causal, before_lean}) == 3

    orig_read_bytes = Path.read_bytes
    patched_target = {"path": None}

    def fake_read_bytes(self: Path) -> bytes:
        data = orig_read_bytes(self)
        if self.as_posix().endswith("/research_pipeline/" + patched_target["path"]):
            return data + b"\n# contract-bump\n"
        return data

    monkeypatch.setattr(Path, "read_bytes", fake_read_bytes)

    for path in (
        "runtime/lean/market_io.py", "runtime/lean/native_data.py",
        "runtime/lean/inputs.py", "runtime/lean/execution.py",
        "runtime/lean_financial_day.py", "runtime/lean_native_direct.py",
        "runtime/adapters/minute_adjustment.py", "data_plane/minute_adjustment.py",
    ):
        patched_target["path"] = path
        assert project_worker_adapter_hash(plain_manifest) == before_plain
        assert project_worker_adapter_hash(causal_manifest) == before_causal
        assert project_worker_adapter_hash(lean_manifest) != before_lean

    patched_target["path"] = "platform/project_causal_contract.py"
    assert project_worker_adapter_hash(plain_manifest) == before_plain
    assert project_worker_adapter_hash(causal_manifest) != before_causal
    assert project_worker_adapter_hash(lean_manifest) == before_lean
