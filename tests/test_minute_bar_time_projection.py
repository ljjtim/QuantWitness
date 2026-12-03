from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest

from research_pipeline.runtime.adapters.minute_io import _normalized_bar_batch


def _batch(times):
    starts = [None if value is None else value - timedelta(minutes=1) for value in times]
    n = len(times)
    return pa.record_batch({
        "code": ["000001.XSHE"] * n, "dt": times, "bar_start": starts,
        "trading_date": [None if value is None else value.date() for value in times],
        "session_id": ["day"] * n, "interval_minutes": [1] * n,
        "open": [10.0] * n, "high": [10.1] * n, "low": [9.9] * n,
        "close": [10.0] * n, "volume": [100] * n, "avg": [10.0] * n,
        "completed": [True] * n, "bar_status": ["complete"] * n,
    })


@pytest.mark.parametrize("year,month", [(1991, 7), (2021, 10)])
def test_naive_bar_times_keep_local_instant_and_completed_bar_boundary(year, month):
    values = [datetime(year, month, 8, 9, 31), None, datetime(year, month, 8, 15)]
    result = _normalized_bar_batch(_batch(values), "a" * 64, "partition")
    expected = [None if value is None else value.replace(tzinfo=ZoneInfo("Asia/Shanghai")) for value in values]
    assert result["bar_end"].to_pylist() == expected
    assert result["available_time"].to_pylist() == expected
    assert result["bar_start"].to_pylist() == [None if value is None else value - timedelta(minutes=1) for value in expected]
    assert result.schema.field("bar_end").type == pa.timestamp("us", tz="Asia/Shanghai")


def test_aware_bar_times_keep_original_timezone_and_order():
    values = [datetime(2021, 10, 8, 9, 31, tzinfo=ZoneInfo("Asia/Shanghai")),
              datetime(2021, 10, 8, 15, tzinfo=ZoneInfo("Asia/Shanghai"))]
    result = _normalized_bar_batch(_batch(values), "a" * 64, "partition")
    assert result["bar_end"].to_pylist() == values
    assert result["available_time"].to_pylist() == values
