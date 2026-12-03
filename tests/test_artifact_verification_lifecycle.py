from __future__ import annotations

import pickle
from pathlib import Path

import pytest

from research_pipeline.data_plane import (
    ArtifactResolver,
    DatasetArtifactRef,
    PartitionedDatasetResolver,
    RunScopedArtifactVerification,
    SnapshotIntegrityError,
    activate_artifact_verification,
    build_dataset_artifact_ref,
)
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.runtime.project_operator_runtime import (
    execute_project_worker_attempt,
)
from research_pipeline.runtime.project_operator_worker import _load_input
from research_pipeline.runtime.external_artifact import ExternalArtifactStore

from test_dataset_artifacts import _snapshot
from test_partitioned_dataset_artifacts import _reference
from test_project_operator_partitioned_input import (
    BUDGET,
    _dataset,
    _registry,
    _runtime_input,
)


def test_same_run_validates_each_artifact_content_once(
    tmp_path: Path,
    monkeypatch,
) -> None:
    snapshot = _snapshot(tmp_path)
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    from research_pipeline.data_plane import snapshots

    calls: list[Path] = []
    original = snapshots._sha256

    def counted(path: Path) -> str:
        calls.append(path)
        return original(path)

    monkeypatch.setattr(snapshots, "_sha256", counted)
    from research_pipeline.runtime import external_artifact

    external_calls: list[Path] = []
    original_external = external_artifact.file_sha256

    def counted_external(path: Path) -> str:
        external_calls.append(path)
        return original_external(path)

    monkeypatch.setattr(external_artifact, "file_sha256", counted_external)
    session = RunScopedArtifactVerification("same-run")
    with activate_artifact_verification(session):
        first = ArtifactResolver(tmp_path, max_batch_rows=1).resolve(reference)
        second = ArtifactResolver(tmp_path, max_batch_rows=1).resolve(reference)
        for dataset in (first, second):
            assert sum(
                batch.num_rows
                for batch in dataset.iter_batches(
                    columns=("fld_equity_daily_code",),
                    batch_size=1,
                )
            ) == 2
        store = ExternalArtifactStore(
            tmp_path / "external",
            verification_session=session,
        )
        staging = store.prepare()
        (staging / "payload.bin").write_bytes(b"verified-once")
        commit = store.commit(
            staging,
            artifact_name="payload",
            artifact_type="test.payload.v1",
        )
        assert store.verify(commit.semantic_hash) == commit
        assert store.verify(commit.semantic_hash) == commit

    assert len(calls) == len(reference.partitions)
    assert session.count("parquet_snapshot") == 1
    assert session.count("dataset_artifact") == 1
    assert len(external_calls) == 1
    assert session.count("external_artifact") == 1


def test_two_real_project_workers_share_supervisor_validation_without_rehash(
    tmp_path: Path,
) -> None:
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    registry = _registry(tmp_path / "project")
    implementation_id = next(iter(registry.implementation_identities))
    runtime_input = _runtime_input(dataset)
    partition = dataset.partitions[0]
    verified_partition_id = typed_canonical_hash(partition.to_dict())
    session = RunScopedArtifactVerification("worker-run")

    with activate_artifact_verification(session):
        verified = PartitionedDatasetResolver(
            {"minute_data": dataset_root}
        ).resolve_partition(dataset, partition.partition_key)
        assert typed_canonical_hash(verified.reference.to_dict()) == verified_partition_id
        for worker_number in (1, 2):
            attempt_root = tmp_path / f"worker-{worker_number}"
            attempt_root.mkdir()
            result = execute_project_worker_attempt(
                registry=registry,
                implementation_id=implementation_id,
                node_id="factor",
                run_id=session.run_id,
                attempt_id=f"attempt-{worker_number}",
                attempt_root=attempt_root,
                inputs=(runtime_input,),
                parameters={},
                fixed_clock="2026-08-25T00:00:00+08:00",
                root_seed=0,
                budget=BUDGET,
                partition_key=partition.partition_key,
                dataset_roots={"minute_data": dataset_root},
                verified_partition_id=verified_partition_id,
            )
            assert result.outputs
            assert not (attempt_root / "task.json").exists()

    assert session.count("partitioned_dataset") == 1
    with pytest.raises(ValueError, match="project_input_invocation_mismatch"):
        _load_input(
            {
                "input_kind": "file",
                "invocation": {"run_id": "other-run", "attempt_id": "attempt-1"},
            },
            attempt_root=tmp_path,
            run_id=session.run_id,
            attempt_id="attempt-1",
        )


def test_new_run_revalidates_and_rejects_changed_content(tmp_path: Path) -> None:
    snapshot = _snapshot(tmp_path)
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    first_run = RunScopedArtifactVerification("first-run")
    with activate_artifact_verification(first_run):
        ArtifactResolver(tmp_path).resolve(reference)

    partition = next(snapshot.rglob("*.parquet"))
    partition.write_bytes(partition.read_bytes() + b"changed-after-run")

    second_run = RunScopedArtifactVerification("second-run")
    with activate_artifact_verification(second_run):
        with pytest.raises(SnapshotIntegrityError, match="Parquet 文件损坏"):
            ArtifactResolver(tmp_path).resolve(reference)
    assert second_run.count("parquet_snapshot") == 0


def test_reused_handle_still_enforces_columns_partitions_and_identity(
    tmp_path: Path,
) -> None:
    snapshot = _snapshot(tmp_path / "dataset")
    reference = build_dataset_artifact_ref(
        snapshot,
        allowed_root=tmp_path / "dataset",
    )
    session = RunScopedArtifactVerification("constraints-run")
    with pytest.raises(TypeError, match="不允许序列化"):
        pickle.dumps(session)
    with activate_artifact_verification(session):
        dataset = ArtifactResolver(tmp_path / "dataset").resolve(reference)
        with pytest.raises(SnapshotIntegrityError, match="未批准列"):
            tuple(dataset.iter_batches(columns=("not_admitted",)))

        drift = DatasetArtifactRef(
            **{**reference.__dict__, "schema_hash": "0" * 64}
        )
        with pytest.raises(SnapshotIntegrityError, match="schema_hash 漂移"):
            ArtifactResolver(tmp_path / "dataset").resolve(drift)

        partitioned = _reference(tmp_path / "partitioned")
        resolver = PartitionedDatasetResolver(
            {"minute_data": tmp_path / "partitioned"}
        )
        resolved = resolver.resolve_partition(partitioned, "2023-01")
        with pytest.raises(SnapshotIntegrityError, match="未批准列"):
            tuple(resolved.iter_batches(columns=("not_admitted",)))
        with pytest.raises(SnapshotIntegrityError, match="不存在或不唯一"):
            resolver.resolve_partition(partitioned, "2099-01")
