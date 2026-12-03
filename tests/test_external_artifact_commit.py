from __future__ import annotations

import json
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime import ExternalArtifactCommit, ExternalArtifactStore, RuntimeIntegrityError


def _write_fixture(staging) -> None:
    (staging / "metadata.json").write_text(json.dumps({"kind": "fixture"}), encoding="utf-8")
    partition = staging / "session=2026-07-18"
    partition.mkdir()
    pq.write_table(
        pa.table({"code": ["000001.XSHE", "000002.XSHE"], "value": [1.0, 2.0]}),
        partition / "part-000.parquet",
    )


def test_external_artifact_commit_round_trip_schema_rows_and_tamper(tmp_path) -> None:
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    _write_fixture(staging)
    committed = store.commit(
        staging,
        artifact_name="panel",
        artifact_type="research.cross-sectional-panel.v1",
    )
    assert committed == ExternalArtifactCommit.from_dict(committed.to_dict())
    assert committed.row_counts == {"session=2026-07-18/part-000.parquet": 2}
    assert set(committed.schema_hashes) == set(committed.row_counts)
    assert committed.artifact_ref.artifact_key == committed.semantic_hash
    assert store.verify(committed.semantic_hash) == committed

    content = store.objects_root / committed.semantic_hash / "metadata.json"
    content.write_text("tampered", encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="漂移"):
        store.verify(committed.semantic_hash)


@pytest.mark.parametrize("strict", [False, True])
def test_new_commit_scans_payload_only_at_required_boundaries(tmp_path, monkeypatch, strict):
    import research_pipeline.runtime.external_artifact as implementation

    monkeypatch.setenv("QUANTWITNESS_STRICT_AUDIT", "1" if strict else "0")
    original_walk = implementation.PathRolePolicy._walk_resolved
    original_hash = implementation.file_sha256
    walks = []
    hashes = []

    def walk(policy, root):
        walks.append(root)
        return original_walk(policy, root)

    def digest(path):
        hashes.append(path)
        return original_hash(path)

    monkeypatch.setattr(implementation.PathRolePolicy, "_walk_resolved", walk)
    monkeypatch.setattr(implementation, "file_sha256", digest)
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    _write_fixture(staging)
    commit = store.commit(staging, artifact_name="panel", artifact_type="panel.v1")

    published = store.objects_root / commit.semantic_hash
    assert walks == ([staging, published] if strict else [staging])
    assert len(hashes) == len(commit.files) * len(walks)


def test_external_artifact_content_identity_ignores_publish_transaction(tmp_path) -> None:
    first_store = ExternalArtifactStore(tmp_path / "first")
    second_store = ExternalArtifactStore(tmp_path / "second")
    first_staging = first_store.prepare()
    second_staging = second_store.prepare()
    _write_fixture(first_staging)
    _write_fixture(second_staging)

    first = first_store.commit(
        first_staging,
        artifact_name="panel",
        artifact_type="research.cross-sectional-panel.v1",
    )
    second = second_store.commit(
        second_staging,
        artifact_name="panel",
        artifact_type="research.cross-sectional-panel.v1",
    )

    assert first.commit_token != second.commit_token
    assert first.semantic_hash == second.semantic_hash
    assert first.manifest_hash == second.manifest_hash
    assert first.artifact_ref == second.artifact_ref


def test_external_artifact_content_change_changes_identity(tmp_path) -> None:
    first_store = ExternalArtifactStore(tmp_path / "first")
    second_store = ExternalArtifactStore(tmp_path / "second")
    first_staging = first_store.prepare()
    second_staging = second_store.prepare()
    _write_fixture(first_staging)
    _write_fixture(second_staging)
    (second_staging / "metadata.json").write_text(
        json.dumps({"kind": "changed"}),
        encoding="utf-8",
    )

    first = first_store.commit(
        first_staging,
        artifact_name="panel",
        artifact_type="research.cross-sectional-panel.v1",
    )
    second = second_store.commit(
        second_staging,
        artifact_name="panel",
        artifact_type="research.cross-sectional-panel.v1",
    )

    assert first.semantic_hash != second.semantic_hash
    assert first.manifest_hash != second.manifest_hash
    assert first.artifact_ref != second.artifact_ref


def test_external_artifact_rejects_invalid_publish_transaction_token() -> None:
    digest = "a" * 64
    with pytest.raises(RuntimeIntegrityError, match="commit_token"):
        ExternalArtifactCommit.build(
            artifact_name="panel",
            artifact_type="research.cross-sectional-panel.v1",
            commit_token="../outside",
            files={"part.bin": digest},
            schema_hashes={},
            row_counts={},
        )


@pytest.mark.parametrize("kill_phase", ["manifest_written", "before_commit"])
def test_kill_before_atomic_commit_exposes_no_object(tmp_path, kill_phase) -> None:
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    _write_fixture(staging)

    def kill(phase: str) -> None:
        if phase == kill_phase:
            raise RuntimeError(f"kill:{phase}")

    with pytest.raises(RuntimeError, match="kill"):
        store.commit(
            staging,
            artifact_name="panel",
            artifact_type="research.cross-sectional-panel.v1",
            phase_hook=kill,
        )
    assert not any(store.objects_root.iterdir())
    assert staging.is_dir()


def test_external_artifact_rejects_outside_staging_and_empty_directory(tmp_path) -> None:
    store = ExternalArtifactStore(tmp_path / "external")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "data.bin").write_bytes(b"x")
    with pytest.raises(RuntimeIntegrityError, match="越界"):
        store.commit(outside, artifact_name="x", artifact_type="x.v1")

    empty = store.prepare()
    with pytest.raises(RuntimeIntegrityError, match="空目录"):
        store.commit(empty, artifact_name="x", artifact_type="x.v1")


def test_external_artifact_read_only_open_does_not_create_missing_root(tmp_path) -> None:
    missing = tmp_path / "missing-external"
    with pytest.raises(RuntimeIntegrityError, match="只读打开时目录不存在"):
        ExternalArtifactStore(missing, create=False)
    assert not missing.exists()


def test_external_artifact_binds_nested_domain_manifests_and_actual_input_snapshot(tmp_path) -> None:
    store = ExternalArtifactStore(tmp_path / "external")
    source = tmp_path / "panel"
    source.mkdir()
    (source / "manifest.json").write_text('{"panel":"v1"}', encoding="utf-8")
    (source / "COMMITTED").write_text("domain-marker", encoding="ascii")
    pq.write_table(pa.table({"value": [1, 2]}), source / "part.parquet")
    staging = store.prepare()
    shutil.copytree(source, staging / "panel")
    commit = store.commit(staging, artifact_name="panel", artifact_type="panel.v1")
    assert "panel/manifest.json" in commit.files
    assert "panel/COMMITTED" in commit.files
    store.verify_snapshot(commit, source, prefix="panel")

    (source / "manifest.json").write_text('{"panel":"tampered"}', encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="实际输入目录"):
        store.verify_snapshot(commit, source, prefix="panel")


def test_import_verified_preserves_partition_identity_and_source(tmp_path):
    """跨运行复制后，分钟分区身份仍可验证且原工件不变。"""
    from datetime import datetime, timezone
    import os
    from research_pipeline.data_plane.partitioned_artifacts import inspect_parquet_partition

    source = ExternalArtifactStore(tmp_path / "source")
    target = ExternalArtifactStore(tmp_path / "target")
    staging = source.prepare()
    _write_fixture(staging)
    relative = "session=2026-07-18/part-000.parquet"
    timestamp = 1704159060000000000
    os.utime(staging / relative, ns=(timestamp, timestamp))
    arguments = dict(
        partition_key="2026-07-18",
        logical_start=datetime(2026, 7, 18, tzinfo=timezone.utc),
        logical_end=datetime(2026, 7, 19, tzinfo=timezone.utc),
        root_role="runtime_artifact", source_kind="runtime_derived",
        sort_keys=("code",), lineage={"operator_id": "research.features.intraday"},
    )
    expected = inspect_parquet_partition(staging / relative, allowed_root=staging, **arguments)
    (staging / "partition.json").write_text(json.dumps(expected.to_dict()), encoding="utf-8")
    committed = source.commit(staging, artifact_name="features", artifact_type="research.minute-features.v1")
    imported = target.import_verified(source, committed)
    original = source.objects_root / committed.semantic_hash
    recovered = target.objects_root / imported.semantic_hash
    assert imported == committed
    assert inspect_parquet_partition(recovered / relative, allowed_root=recovered, **arguments) == expected
    assert inspect_parquet_partition(original / relative, allowed_root=original, **arguments) == expected
    assert pq.read_table(recovered / relative).num_rows == 2


def test_checkpoint_decode_and_import_share_source_verification_only_within_call(tmp_path, monkeypatch):
    from research_pipeline.data_plane.verification_lifecycle import RunScopedArtifactVerification
    from research_pipeline.runtime.execution_service import RuntimeExecutionService
    from research_pipeline.runtime.operator_runtime import RuntimeNodeOutputs, RuntimeNodeValue
    import research_pipeline.runtime.external_artifact as external_module

    source_root = tmp_path / "source"
    source = ExternalArtifactStore(source_root)
    staging = source.prepare()
    _write_fixture(staging)
    commit = source.commit(staging, artifact_name="panel", artifact_type="panel.v1")
    content = RuntimeNodeOutputs.single(RuntimeNodeValue.external(commit)).checkpoint_bytes()
    reads = []
    original = external_module.file_sha256
    def hash_file(path):
        if source_root in path.parents:
            reads.append(path.relative_to(source.objects_root / commit.semantic_hash).as_posix())
        return original(path)
    monkeypatch.setattr(external_module, "file_sha256", hash_file)
    for index in range(2):
        current = ExternalArtifactStore(
            source_root, create=False,
            verification_session=RunScopedArtifactVerification(f"import-{index}"),
        )
        outputs = RuntimeExecutionService._decode_outputs(content, current)
        target = ExternalArtifactStore(tmp_path / f"target-{index}")
        imported = target.import_verified(current, outputs.values["panel"].external_commit)
        assert imported == commit
        assert sorted(reads) == sorted(list(commit.files) * (index + 1))
        assert target.verify(imported.semantic_hash) == commit
    (source.objects_root / commit.semantic_hash / "metadata.json").write_text("changed", encoding="utf-8")
    fresh = ExternalArtifactStore(
        source_root, create=False,
        verification_session=RunScopedArtifactVerification("next-import"),
    )
    with pytest.raises(RuntimeIntegrityError, match="漂移"):
        RuntimeExecutionService._decode_outputs(content, fresh)
