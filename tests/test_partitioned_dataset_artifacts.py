from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane import (
    DatasetPartitionRef,
    PartitionedDatasetRef,
    PartitionedDatasetResolver,
    SnapshotIntegrityError,
    inspect_parquet_partition,
)


CHINA_TZ = timezone(timedelta(hours=8))


def _write_month(root: Path, year: int, month: int, rows: list[dict[str, object]]) -> Path:
    target = root / "stock" / f"year={year:04d}" / f"month={month:02d}" / "data.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema((
        pa.field("code", pa.string(), nullable=False),
        pa.field("dt", pa.timestamp("us"), nullable=False),
        pa.field("volume", pa.float64(), nullable=False),
        pa.field("unused", pa.float64(), nullable=False),
    ))
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), target, row_group_size=1)
    return target


def _reference(root: Path) -> PartitionedDatasetRef:
    january = _write_month(root, 2023, 1, [
        {
            "code": "000001.XSHE",
            "dt": datetime(2023, 1, 3, 9, 31),
            "volume": 10.0,
            "unused": 1.0,
        },
        {
            "code": "000002.XSHE",
            "dt": datetime(2023, 1, 3, 9, 31),
            "volume": 20.0,
            "unused": 2.0,
        },
    ])
    february = _write_month(root, 2023, 2, [
        {
            "code": "000001.XSHE",
            "dt": datetime(2023, 2, 1, 9, 31),
            "volume": 30.0,
            "unused": 3.0,
        }
    ])
    lineage = {"request_id": "raw_stock_minute", "scan_plan_id": "plan-1"}
    partitions = (
        inspect_parquet_partition(
            january,
            allowed_root=root,
            partition_key="2023-01",
            logical_start=datetime(2023, 1, 1, tzinfo=CHINA_TZ),
            logical_end=datetime(2023, 2, 1, tzinfo=CHINA_TZ),
            root_role="minute_data",
            source_kind="catalog_raw",
            sort_keys=("code", "dt"),
            lineage=lineage,
        ),
        inspect_parquet_partition(
            february,
            allowed_root=root,
            partition_key="2023-02",
            logical_start=datetime(2023, 2, 1, tzinfo=CHINA_TZ),
            logical_end=datetime(2023, 3, 1, tzinfo=CHINA_TZ),
            root_role="minute_data",
            source_kind="catalog_raw",
            sort_keys=("code", "dt"),
            lineage=lineage,
        ),
    )
    return PartitionedDatasetRef(
        dataset_id="cn_equity.minute_bar@3/raw_stock_minute",
        timestamp_field="dt",
        instrument_field="code",
        instruments=("000001.XSHE",),
        allowed_columns=("code", "dt", "volume", "unused"),
        partitions=partitions,
        lineage=lineage,
    )


def test_partitioned_dataset_round_trip_and_single_partition_scan(tmp_path: Path) -> None:
    reference = _reference(tmp_path)
    assert PartitionedDatasetRef.from_dict(reference.to_dict()) == reference
    assert [item.partition_key for item in reference.partitions] == ["2023-01", "2023-02"]

    resolver = PartitionedDatasetResolver(
        {"minute_data": tmp_path},
        max_batch_rows=1,
        max_batch_bytes=1024 * 1024,
    )
    partition = resolver.resolve_partition(reference, "2023-01")
    batches = tuple(partition.iter_batches(columns=("code", "dt", "volume"), batch_size=1))
    assert partition.path == tmp_path / "stock/year=2023/month=01/data.parquet"
    assert [batch.to_pylist() for batch in batches] == [[{
        "code": "000001.XSHE",
        "dt": datetime(2023, 1, 3, 9, 31),
        "volume": 10.0,
    }]]


def test_snapshot_universe_scans_all_codes_without_embedding_code_list(
    tmp_path: Path,
) -> None:
    explicit = _reference(tmp_path)
    reference = PartitionedDatasetRef(
        **{
            **explicit.__dict__,
            "instruments": (),
            "universe_snapshot_id": "cn_equity-all-source-rows-2023",
        }
    )
    partition = PartitionedDatasetResolver(
        {"minute_data": tmp_path}
    ).resolve_partition(reference, "2023-01")
    rows = [
        row
        for batch in partition.iter_batches(columns=("code", "dt", "volume"))
        for row in batch.to_pylist()
    ]
    assert [row["code"] for row in rows] == ["000001.XSHE", "000002.XSHE"]


def test_partition_resolver_does_not_require_or_copy_other_months(tmp_path: Path) -> None:
    reference = _reference(tmp_path)
    second = tmp_path / reference.partitions[1].relative_path
    second.unlink()

    resolver = PartitionedDatasetResolver({"minute_data": tmp_path})
    first = resolver.resolve_partition(reference, "2023-01")
    assert first.path.is_file()
    with pytest.raises(SnapshotIntegrityError, match="必须是已存在文件"):
        resolver.resolve_partition(reference, "2023-02")


def test_partitioned_dataset_preserves_typed_empty_partition(tmp_path: Path) -> None:
    target = _write_month(tmp_path, 2023, 1, [])
    lineage = {"request_id": "empty-output", "operator": "feature"}
    partition = inspect_parquet_partition(
        target,
        allowed_root=tmp_path,
        partition_key="2023-01",
        logical_start=datetime(2023, 1, 1, tzinfo=CHINA_TZ),
        logical_end=datetime(2023, 2, 1, tzinfo=CHINA_TZ),
        root_role="runtime_artifact",
        source_kind="runtime_derived",
        sort_keys=("code", "dt"),
        lineage=lineage,
    )
    reference = PartitionedDatasetRef(
        dataset_id="research.minute-features.v1/empty",
        timestamp_field="dt",
        instrument_field="code",
        instruments=("000001.XSHE",),
        allowed_columns=("code", "dt", "volume", "unused"),
        partitions=(partition,),
        lineage=lineage,
    )

    assert partition.row_count == 0
    assert partition.row_groups in {0, 1}
    resolved = PartitionedDatasetResolver(
        {"runtime_artifact": tmp_path}
    ).resolve_partition(reference, "2023-01")
    assert sum(
        batch.num_rows
        for batch in resolved.iter_batches(columns=("code", "dt"))
    ) == 0


@pytest.mark.parametrize("drift", ["content", "schema", "path"])
def test_partition_source_drift_fails_closed(tmp_path: Path, drift: str) -> None:
    reference = _reference(tmp_path)
    first = reference.partitions[0]
    if drift == "content":
        _write_month(tmp_path, 2023, 1, [{
            "code": "000001.XSHE",
            "dt": datetime(2023, 1, 3, 9, 31),
            "volume": 99.0,
            "unused": 1.0,
        }])
        changed = reference
    elif drift == "schema":
        target = tmp_path / first.relative_path
        pq.write_table(pa.table({
            "code": ["000001.XSHE"],
            "dt": [datetime(2023, 1, 3, 9, 31)],
            "volume": [10.0],
        }), target)
        changed = reference
    else:
        changed_partition = DatasetPartitionRef(
            **{
                **first.__dict__,
                "relative_path": "stock/year=2023/month=03/data.parquet",
            }
        )
        changed = PartitionedDatasetRef(
            **{
                **reference.__dict__,
                "partitions": (changed_partition, reference.partitions[1]),
            }
        )
    resolver = PartitionedDatasetResolver({"minute_data": tmp_path})
    with pytest.raises(SnapshotIntegrityError):
        resolver.resolve_partition(changed, "2023-01")


def test_partition_manifest_rejects_reordered_or_overlapping_months(tmp_path: Path) -> None:
    reference = _reference(tmp_path)
    with pytest.raises(SnapshotIntegrityError, match="按 key 排序"):
        PartitionedDatasetRef(
            **{**reference.__dict__, "partitions": tuple(reversed(reference.partitions))}
        )

    second = reference.partitions[1]
    overlap = DatasetPartitionRef(
        **{
            **second.__dict__,
            "logical_start": datetime(2023, 1, 31, tzinfo=CHINA_TZ),
        }
    )
    with pytest.raises(SnapshotIntegrityError, match="时间重叠"):
        PartitionedDatasetRef(
            **{**reference.__dict__, "partitions": (reference.partitions[0], overlap)}
        )


def test_partition_scan_rejects_unapproved_column_and_large_batch(tmp_path: Path) -> None:
    reference = _reference(tmp_path)
    resolver = PartitionedDatasetResolver(
        {"minute_data": tmp_path},
        max_batch_rows=1,
        max_batch_bytes=1,
    )
    partition = resolver.resolve_partition(reference, "2023-01")
    with pytest.raises(SnapshotIntegrityError, match="未批准列"):
        tuple(partition.iter_batches(columns=("missing",)))
    with pytest.raises(SnapshotIntegrityError, match="batch_size"):
        tuple(partition.iter_batches(columns=("code",), batch_size=2))
    with pytest.raises(SnapshotIntegrityError, match="RecordBatch"):
        tuple(partition.iter_batches(columns=("code",), batch_size=1))
