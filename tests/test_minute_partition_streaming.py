from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane import (
    PartitionedDatasetRef,
    PartitionedDatasetResolver,
    ProviderExecutionError,
    VerifiedMinutePartitionStream,
    inspect_parquet_partition,
)


CHINA_TZ = timezone(timedelta(hours=8))


def _rows(*, code: str = "000001.XSHE", count: int = 240):
    result = []
    for index in range(count):
        if index < 120:
            current = datetime(2023, 1, 3, 9, 31) + timedelta(minutes=index)
        else:
            current = datetime(2023, 1, 3, 13, 1) + timedelta(minutes=index - 120)
        result.append({"code": code, "dt": current, "volume": float(index)})
    return result


def _stream(tmp_path: Path, rows: list[dict[str, object]], *, row_group_size: int = 37):
    target = tmp_path / "stock/year=2023/month=01/data.parquet"
    target.parent.mkdir(parents=True)
    schema = pa.schema((
        pa.field("code", pa.string(), nullable=False),
        pa.field("dt", pa.timestamp("us"), nullable=False),
        pa.field("volume", pa.float64(), nullable=False),
    ))
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), target, row_group_size=row_group_size)
    lineage = {
        "minute_asset_class": "cn_stock",
        "minute_session_policy_ref": "session.cn_stock.minute.v1",
    }
    partition = inspect_parquet_partition(
        target,
        allowed_root=tmp_path,
        partition_key="2023-01",
        logical_start=datetime(2023, 1, 1, tzinfo=CHINA_TZ),
        logical_end=datetime(2023, 2, 1, tzinfo=CHINA_TZ),
        root_role="minute_data",
        source_kind="catalog_raw",
        sort_keys=("code", "dt"),
        lineage=lineage,
    )
    reference = PartitionedDatasetRef(
        dataset_id="minute/test",
        timestamp_field="dt",
        instrument_field="code",
        instruments=tuple(sorted({str(row["code"]) for row in rows})),
        allowed_columns=("code", "dt", "volume"),
        partitions=(partition,),
        lineage=lineage,
    )
    resolved = PartitionedDatasetResolver({"minute_data": tmp_path}).resolve_partition(
        reference, "2023-01"
    )
    return VerifiedMinutePartitionStream(
        resolved,
        asset_class="cn_stock",
        interval_minutes=1,
        session_policy_ref="session.cn_stock.minute.v1",
    )


def test_stream_checks_across_batches_without_materializing_table(tmp_path: Path) -> None:
    stream = _stream(tmp_path, _rows(), row_group_size=17)
    batches = tuple(stream.iter_batches(columns=("code", "dt", "volume"), batch_size=31))
    assert sum(batch.num_rows for batch in batches) == 240
    stream.assert_complete()
    assert "to_table" not in stream._validate_and_project.__code__.co_names
    assert "to_pylist" not in stream._validate_and_project.__code__.co_names


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda rows: rows[:-1], "240 根"),
        (lambda rows: [*rows[:10], rows[9], *rows[10:]], "严格递增"),
        (lambda rows: [*rows[:10], {**rows[10], "volume": -1.0}, *rows[11:]], "有限非负"),
        (lambda rows: [*rows[:10], {**rows[10], "dt": datetime(2023, 1, 3, 12, 0)}, *rows[11:]], "completed-bar"),
    ],
)
def test_stream_rejects_research_relevant_minute_failures(tmp_path: Path, mutate, message: str) -> None:
    stream = _stream(tmp_path, mutate(_rows()))
    with pytest.raises(ProviderExecutionError, match=message):
        tuple(stream.iter_batches(columns=("code", "dt", "volume"), batch_size=41))


def test_stream_requires_complete_consumption_and_expected_daily_keys(tmp_path: Path) -> None:
    stream = _stream(tmp_path, _rows())
    iterator = stream.iter_batches(columns=("code", "dt", "volume"), batch_size=20)
    next(iterator)
    with pytest.raises(ProviderExecutionError, match="未完整消费"):
        stream.assert_complete()

    checked = _stream(tmp_path / "checked", _rows())
    checked.expected_instrument_days = frozenset({
        ("000001.XSHE", datetime(2023, 1, 3).date()),
        ("000002.XSHE", datetime(2023, 1, 3).date()),
    })
    with pytest.raises(ProviderExecutionError, match="日线键不一致"):
        tuple(checked.iter_batches(columns=("code", "dt", "volume")))


class _MemoryPartition:
    def __init__(self, table):
        self.table = table

    def iter_batches(self, *, columns, batch_size):
        yield from self.table.select(columns).to_batches(max_chunksize=batch_size)


def _memory_stream(rows, *, aware=False):
    table = pa.Table.from_pylist(rows)
    if aware:
        index = table.schema.get_field_index("dt")
        aware_times = pa.array([row["dt"].replace(tzinfo=CHINA_TZ) for row in rows],
                               type=pa.timestamp("us", "UTC"))
        table = table.set_column(index, "dt", aware_times)
    return VerifiedMinutePartitionStream(_MemoryPartition(table), asset_class="cn_stock",
        interval_minutes=1, session_policy_ref="session.cn_stock.minute.v1")


@pytest.mark.parametrize("batch_size", [1, 119, 120, 239, 240, 241, 65536])
@pytest.mark.parametrize("aware", [False, True])
def test_stock_batch_counts_across_days_codes_and_timezone(batch_size, aware):
    rows = []
    for code in ("000001.XSHE", "000002.XSHE"):
        for offset in (0, 1):
            rows.extend({**row, "dt": row["dt"] + timedelta(days=offset)} for row in _rows(code=code))
    stream = _memory_stream(rows, aware=aware)
    batches = list(stream.iter_batches(columns=("volume",), batch_size=batch_size))
    assert sum(batch.num_rows for batch in batches) == 960
    assert all(batch.schema.names == ["volume"] for batch in batches)
    stream.assert_complete()


@pytest.mark.parametrize(("field", "value", "message"), [
    ("code", None, "不能缺失"), ("code", "", "不能缺失"),
    ("dt", None, "不能缺失"),
    ("dt", datetime(2023, 1, 3, 10, 10, 0, 1), "completed-bar"),
    ("volume", float("nan"), "有限非负"),
    ("volume", float("inf"), "有限非负"),
    ("volume", None, "有限非负"),
])
def test_stock_batch_rejects_invalid_values(field, value, message):
    rows = _rows()
    rows[39] = {**rows[39], field: value}
    stream = _memory_stream(rows)
    with pytest.raises(ProviderExecutionError, match=message):
        list(stream.iter_batches(columns=("volume",), batch_size=39))


def test_stock_order_rejected_at_batch_boundary():
    rows = _rows() + _rows(code="000000.XSHE")
    stream = _memory_stream(rows)
    with pytest.raises(ProviderExecutionError, match="严格递增"):
        list(stream.iter_batches(columns=("volume",), batch_size=240))
