"""列式转行保持空值、精度、切片及批次间的完整值。"""
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest

from research_pipeline.platform.arrow_rows import record_batch_rows


@pytest.mark.parametrize("dtype,values", [
    (pa.string(), ["来源身份" * 12, None, "另一份来源", "来源身份" * 12]),
    (pa.large_string(), ["", "中文证券", None, "中文证券"]),
    (pa.date32(), [date(2021, 10, 8), None, date(2021, 10, 11), date(2021, 10, 8)]),
    (pa.date64(), [date(2021, 10, 8), None, date(2021, 10, 11), date(2021, 10, 8)]),
    (pa.timestamp("us", tz="Asia/Shanghai"), [
        datetime(2021, 10, 8, 9, 31, tzinfo=ZoneInfo("Asia/Shanghai")), None,
        datetime(2021, 10, 8, 9, 32, tzinfo=ZoneInfo("Asia/Shanghai")),
        datetime(2021, 10, 8, 9, 31, tzinfo=ZoneInfo("Asia/Shanghai"))]),
    (pa.timestamp("ns", tz="Asia/Shanghai"), [1633656660000000001, None, 1633656660000000002, 1633656660000000001]),
    (pa.int64(), [2**60, None, 2**60 + 1, 2**60]),
    (pa.decimal128(20, 4), [Decimal("1.2345"), None, Decimal("2.0001"), Decimal("1.2345")]),
])
def test_rows_preserve_arrow_values_and_slices(dtype, values):
    batch = pa.record_batch([pa.array(values, type=dtype)], names=["value"])
    for source in (batch, batch.slice(1, 2), batch.slice(0, 0)):
        assert list(record_batch_rows(source)) == source.to_pylist()


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string(), pa.date32(), pa.date64()])
def test_rows_preserve_all_null_columns(dtype):
    batch = pa.record_batch([pa.nulls(4, type=dtype)], names=["value"])
    assert list(record_batch_rows(batch)) == batch.to_pylist()


def test_rows_do_not_reuse_dictionary_indices_across_batches():
    for values in (["A", "B", "A"], ["B", "A", "B"]):
        batch = pa.record_batch([pa.array(values)], names=["code"])
        assert list(record_batch_rows(batch)) == [{"code": value} for value in values]


@pytest.mark.parametrize("dtype,values", [
    (pa.int64(), [-(2**63), 2**63 - 1, 0]),
    (pa.uint64(), [0, 2**64 - 1, 2**63 + 1]),
    (pa.float32(), [1.25, -0.0, float("inf")]),
    (pa.float64(), [1.23456789012345, -0.0, -float("inf")]),
    (pa.bool_(), [True, False, True]),
    (pa.string(), ["证券甲", "证券乙", "证券甲"]),
])
def test_nonnull_primitive_conversion_preserves_values_and_types(dtype, values):
    import math

    batch = pa.record_batch([pa.array(values, type=dtype)], names=["value"])
    for source in (batch, batch.slice(1, 1), batch.slice(0, 0)):
        actual = list(record_batch_rows(source))
        expected = source.to_pylist()
        assert actual == expected
        for left, right in zip(actual, expected):
            assert type(left["value"]) is type(right["value"])
            if isinstance(left["value"], float) and left["value"] == 0:
                assert math.copysign(1, left["value"]) == math.copysign(1, right["value"])


def test_nonnull_float_nan_remains_nan():
    import math

    batch = pa.record_batch([pa.array([float("nan"), 1.0])], names=["value"])
    actual = list(record_batch_rows(batch))
    assert math.isnan(actual[0]["value"])
    assert actual[1]["value"] == 1.0
