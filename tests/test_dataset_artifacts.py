from __future__ import annotations

from dataclasses import replace
from datetime import date
import pickle

import pyarrow as pa
import pytest

from research_pipeline.data_plane import (
    ArtifactResolver,
    DatasetArtifactRef,
    DatasetFilter,
    SnapshotIntegrityError,
    build_dataset_artifact_ref,
    build_logical_snapshot,
    publish_parquet_snapshot,
)
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision

from test_data_plane_provider_contract import _plan


def _snapshot(tmp_path, *, policy=None):
    plan = _plan(end=date(2025, 2, 10))
    if policy is not None:
        plan = replace(plan, snapshot_layout=policy)
    table = pa.table(
        {
            "fld_equity_daily_date": [date(2025, 1, 2), date(2025, 2, 3)],
            "fld_equity_daily_code": ["000001.XSHE", "000001.XSHE"],
            "fld_equity_daily_close": [10.0, 11.0],
        }
    )
    revision = SourceRevision(
        "bars", "duckdb", (SourceFileEvidence("source.duckdb", 10, 20),),
        "schema", "2025-02-03", "metadata",
    )
    logical = build_logical_snapshot(
        plan,
        source_revisions=(revision,),
        output_schema=table.schema,
        provider_version="duckdb-provider-v1",
        compiler_version="sql-v1",
    )
    return publish_parquet_snapshot(
        batches=table.to_batches(max_chunksize=1),
        schema=table.schema,
        plan=plan,
        logical_snapshot=logical,
        root=tmp_path,
    )


def test_verified_dataset_scans_batches_with_projection_and_filter(tmp_path) -> None:
    snapshot = _snapshot(tmp_path)
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    dataset = ArtifactResolver(tmp_path, max_batch_rows=1).resolve(reference)

    batches = tuple(
        dataset.iter_batches(
            columns=("fld_equity_daily_code", "fld_equity_daily_close"),
            filters=(DatasetFilter("fld_equity_daily_close", "ge", 11.0),),
            batch_size=1,
        )
    )

    assert sum(batch.num_rows for batch in batches) == 1
    assert max(batch.num_rows for batch in batches) <= 1
    assert batches[0].schema.names == ["fld_equity_daily_code", "fld_equity_daily_close"]
    assert DatasetArtifactRef.from_dict(reference.to_dict()) == reference
    with pytest.raises(TypeError, match="不允许 pickle"):
        pickle.dumps(dataset)

    second_worker = ArtifactResolver(tmp_path, max_batch_rows=1).resolve(reference)
    assert sum(batch.num_rows for batch in second_worker.iter_batches(
        columns=("fld_equity_daily_code",), batch_size=1,
    )) == 2

def test_artifact_resolver_rejects_escape_tamper_incomplete_and_drift(tmp_path) -> None:
    snapshot = _snapshot(tmp_path)
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    resolver = ArtifactResolver(tmp_path)

    payload = reference.to_dict()
    payload["relative_path"] = "../escape"
    with pytest.raises(SnapshotIntegrityError, match="越界"):
        DatasetArtifactRef.from_dict(payload)
    payload["relative_path"] = "C:/escape"
    with pytest.raises(SnapshotIntegrityError, match="越界"):
        DatasetArtifactRef.from_dict(payload)

    marker = snapshot / "COMMITTED"
    marker.unlink()
    with pytest.raises(SnapshotIntegrityError, match="提交标记"):
        resolver.resolve(reference)
    marker.write_text(reference.physical_snapshot_id, encoding="utf-8")

    drift = reference.to_dict()
    drift["schema_hash"] = "0" * 64
    with pytest.raises(SnapshotIntegrityError, match="schema_hash 漂移"):
        resolver.resolve(DatasetArtifactRef.from_dict(drift))

    file_path = next(snapshot.rglob("*.parquet"))
    file_path.write_bytes(file_path.read_bytes() + b"tampered")
    with pytest.raises(SnapshotIntegrityError, match="损坏"):
        resolver.resolve(reference)


def test_verified_dataset_rejects_unapproved_columns_and_oversized_batch(tmp_path) -> None:
    snapshot = _snapshot(tmp_path)
    dataset = ArtifactResolver(tmp_path, max_batch_rows=1).resolve(
        build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    )
    with pytest.raises(SnapshotIntegrityError, match="未批准列"):
        tuple(dataset.iter_batches(columns=("unknown",), batch_size=1))
    with pytest.raises(SnapshotIntegrityError, match="超过批准上限"):
        tuple(dataset.iter_batches(columns=("fld_equity_daily_code",), batch_size=2))

    byte_limited = ArtifactResolver(tmp_path, max_batch_bytes=1).resolve(
        build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    )
    with pytest.raises(SnapshotIntegrityError, match="内存上限"):
        tuple(byte_limited.iter_batches(columns=("fld_equity_daily_code",), batch_size=1))
