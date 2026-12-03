from __future__ import annotations

from dataclasses import replace
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane import (
    SnapshotIntegrityError,
    build_logical_snapshot,
    publish_parquet_snapshot,
    verify_parquet_snapshot,
)
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision

from test_data_plane_provider_contract import _plan


def _logical(plan, schema):
    revision = SourceRevision(
        "bars",
        "duckdb",
        (SourceFileEvidence("source.duckdb", 10, 20),),
        "schema",
        "2025-02-03",
        "metadata",
    )
    return build_logical_snapshot(
        plan,
        source_revisions=(revision,),
        output_schema=schema,
        provider_version="duckdb-provider-v1",
        compiler_version="sql-v1",
    )


def _table():
    return pa.table(
        {
            "fld_equity_daily_date": [date(2025, 1, 2), date(2025, 2, 3)],
            "fld_equity_daily_code": ["000001.XSHE", "000001.XSHE"],
            "fld_equity_daily_close": [10.0, 11.0],
        }
    )


def test_snapshot_publish_is_atomic_deterministic_and_partitioned(tmp_path):
    plan = _plan(end=date(2025, 2, 10))
    table = _table()
    logical = _logical(plan, table.schema)
    first = publish_parquet_snapshot(
        batches=table.to_batches(max_chunksize=1),
        schema=table.schema,
        plan=plan,
        logical_snapshot=logical,
        root=tmp_path,
    )
    second = publish_parquet_snapshot(
        batches=table.to_batches(max_chunksize=2),
        schema=table.schema,
        plan=plan,
        logical_snapshot=logical,
        root=tmp_path,
    )
    first_manifest = verify_parquet_snapshot(first)
    second_manifest = verify_parquet_snapshot(second)
    assert first == second
    assert first_manifest == second_manifest
    assert first_manifest["row_count"] == 2
    assert len(first_manifest["files"]) == 1
    assert not tuple(tmp_path.glob(".staging-*"))


def test_snapshot_corruption_is_rejected(tmp_path):
    plan = _plan(end=date(2025, 2, 10))
    table = _table()
    path = publish_parquet_snapshot(
        batches=table.to_batches(),
        schema=table.schema,
        plan=plan,
        logical_snapshot=_logical(plan, table.schema),
        root=tmp_path,
    )
    file_path = next(path.rglob("*.parquet"))
    file_path.write_bytes(file_path.read_bytes() + b"tampered")
    with pytest.raises(SnapshotIntegrityError, match="损坏"):
        verify_parquet_snapshot(path)


def test_zero_or_more_snapshot_publishes_empty_schema_and_default_rejects(tmp_path):
    table = _table().slice(0, 0)
    default_plan = _plan(end=date(2025, 2, 10))
    with pytest.raises(SnapshotIntegrityError, match="不允许发布空"):
        publish_parquet_snapshot(
            batches=table.to_batches(),
            schema=table.schema,
            plan=default_plan,
            logical_snapshot=_logical(default_plan, table.schema),
            root=tmp_path / "required",
        )

    optional_plan = replace(default_plan, result_cardinality="zero_or_more")
    path = publish_parquet_snapshot(
        batches=table.to_batches(),
        schema=table.schema,
        plan=optional_plan,
        logical_snapshot=_logical(optional_plan, table.schema),
        root=tmp_path / "optional",
    )
    manifest = verify_parquet_snapshot(path)
    parquet = next(path.rglob("*.parquet"))

    assert manifest["row_count"] == 0
    assert manifest["event_min"] is None
    assert manifest["event_max"] is None
    assert pq.ParquetFile(parquet).schema_arrow == table.schema
    assert pq.ParquetFile(parquet).metadata.num_rows == 0
