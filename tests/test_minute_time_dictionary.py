"""分钟时间字典本地化保持历史时区和完整列语义。"""

from datetime import date, datetime, timedelta

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pytest

from research_pipeline.runtime.adapters.minute_io import _normalized_bar_batch


def _batch(times):
    count = len(times)
    return pa.record_batch({
        "code": pa.array((["000002.XSHE", "000001.XSHE", None] * count)[:count]),
        "dt": times,
        "bar_start": pc.subtract(times, pa.scalar(60, type=pa.duration("s"))),
        "trading_date": pa.array([date(2021, 10, 8)] * count, type=pa.date32()),
        "session_id": pa.array(["day"] * count),
        "interval_minutes": pa.array([1] * count, type=pa.int32()),
        "open": pa.array([10.0 + i for i in range(count)]),
        "high": pa.array([10.5 + i for i in range(count)]),
        "low": pa.array([9.5 + i for i in range(count)]),
        "close": pa.array([10.1 + i for i in range(count)]),
        "volume": pa.array([100 + i for i in range(count)], type=pa.int64()),
        "money": pa.array([None] * count, type=pa.float64()),
        "avg": pa.array([10.0] * count, type=pa.float32()),
        "open_interest": pa.array([None] * count, type=pa.float64()),
        "completed": pa.array(([True, False, None] * count)[:count], type=pa.bool_()),
        "bar_status": pa.array(["incomplete"] * count),
        "factor": pa.array([1.25] * count),
        "adjustment_ratio": pa.array([0.8] * count),
        "adjustment_mode": pa.array(["post"] * count),
        "factor_snapshot_hash": pa.array(["factor-source"] * count),
    })


def _original_time(values):
    values = pc.cast(values, pa.timestamp("us", tz=values.type.tz), safe=False)
    if values.type.tz is None:
        values = pa.Array.from_pandas(
            pd.DatetimeIndex(values.to_numpy(zero_copy_only=False)).tz_localize("Asia/Shanghai"),
            type=pa.timestamp("us", tz="Asia/Shanghai"),
        )
    return values


def _assert_full_batch(batch):
    result = _normalized_bar_batch(batch, "snapshot", "partition")
    completed = pc.fill_null(batch["completed"], False)
    end = _original_time(batch["dt"])
    expected = {
        "instrument": pc.cast(batch["code"], pa.string()),
        "bar_start": _original_time(batch["bar_start"]),
        "bar_end": end,
        "available_time": end,
        "trading_date": batch["trading_date"],
        "session_id": pc.cast(batch["session_id"], pa.string()),
        "interval_minutes": pc.cast(batch["interval_minutes"], pa.int64()),
        **{name: batch[name] for name in ("open", "high", "low", "close", "volume", "money", "avg", "open_interest")},
        "completed": completed,
        "quality_status": pc.if_else(completed, "pass", batch["bar_status"]),
        "source_snapshot_hash": pa.repeat(pa.scalar("snapshot"), batch.num_rows),
        "source_partition_id": pa.repeat(pa.scalar("partition"), batch.num_rows),
        **{name: batch[name] for name in ("factor", "adjustment_ratio", "adjustment_mode", "factor_snapshot_hash")},
    }
    assert result.equals(pa.RecordBatch.from_arrays(list(expected.values()), names=list(expected)))
    return result


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
@pytest.mark.parametrize("timezone", [None, "Asia/Shanghai", "UTC", "America/New_York"])
def test_full_columns_keep_timezone_units_nulls_and_row_order(unit, timezone):
    values = pa.array([
        datetime(2021, 10, 8, 15, 0, 0, 123456),
        None,
        datetime(1991, 7, 8, 9, 31, 0, 654321),
        datetime(2021, 10, 8, 15, 0, 0, 123456),
        datetime(1991, 1, 8, 9, 31),
    ], type=pa.timestamp("us"))
    values = pc.cast(values, pa.timestamp(unit, tz=timezone), safe=False)
    result = _assert_full_batch(_batch(values))
    assert result["bar_end"].type == pa.timestamp("us", tz=timezone or "Asia/Shanghai")
    if timezone is None:
        assert result["bar_end"][2].as_py().utcoffset() == timedelta(hours=9)
        assert result["bar_end"][4].as_py().utcoffset() == timedelta(hours=8)


@pytest.mark.parametrize("values", [[], [None, None, None]], ids=["empty", "all-null"])
def test_empty_and_all_null_times(values):
    _assert_full_batch(_batch(pa.array(values, type=pa.timestamp("us"))))


def test_nanoseconds_keep_original_microsecond_truncation():
    values = pa.array([-1, 1633685460123456789, None, -1], type=pa.int64()).cast(pa.timestamp("ns"))
    result = _assert_full_batch(_batch(values))
    assert result["bar_end"].type == pa.timestamp("us", tz="Asia/Shanghai")


@pytest.mark.parametrize("value", [datetime(1991, 4, 14, 2, 30), datetime(1991, 9, 15, 1, 30)], ids=["nonexistent", "ambiguous"])
def test_historical_dst_invalid_local_times_keep_original_errors(value):
    batch = _batch(pa.array([value, value, None], type=pa.timestamp("us")))
    with pytest.raises(Exception) as original:
        _original_time(batch["dt"])
    with pytest.raises(type(original.value)):
        _normalized_bar_batch(batch, "snapshot", "partition")
