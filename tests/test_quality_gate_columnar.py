"""列式门禁保持逐行PIT错误、空值末主键和跨批版本顺序。"""
from dataclasses import replace
from datetime import date, datetime
import random
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest

from research_pipeline.data_plane.gates import QualityGateSession, validate_table
from research_pipeline.data_plane.errors import QualityGateError
from research_pipeline.data_plane.query_ir import DateRangeV1
from test_data_plane_provider_contract import _plan
from test_query_ir_time_ranges import _minute_plan, CODE
from test_snapshot_layout import layout_plan, publish, read_table


def scalar_keys(table, key_fields):
    last = None
    for row in table.to_pylist():
        key = tuple((row[name] is None, row[name]) for name in key_fields)
        if last is not None and key <= last:
            return "重复" if key == last else "乱序", last
        last = key
    return None, last


@pytest.mark.parametrize("batch_size", [1, 7, 100])
@pytest.mark.parametrize("mode", ["sorted", "shuffled", "nan"])
def test_key_order_matches_scalar_tuple_comparison(batch_size, mode):
    for seed in range(12):
        randomizer = random.Random(seed)
        rows = [(randomizer.choice([None, 0, 1, 2]), randomizer.choice([None, "a", "中", "z"])) for _ in range(30)]
        if mode == "sorted":
            rows = sorted(set(rows), key=lambda row: tuple((item is None, item) for item in row))
        elif mode == "nan":
            rows = [(index, value) for index in range(3) for value in [float("-inf"), -0.0, float("nan"), 0.0, float("inf"), None]]
        table = pa.table({"event": pa.array([date(2024, 1, 2)] * len(rows), type=pa.date32()),
            "entity": pa.array([row[0] for row in rows], type=pa.int64()),
            "value": pa.array([row[1] for row in rows], type=pa.float64() if mode == "nan" else pa.string())})
        plan = replace(layout_plan(table), primary_key=("entity", "value", "event"))
        expected, last = scalar_keys(table, plan.primary_key)
        gate = QualityGateSession(plan)
        actual = None
        try:
            for batch in table.to_batches(max_chunksize=batch_size):
                gate.validate_batch(batch)
        except QualityGateError as exc:
            actual = str(exc).rsplit(" ", 1)[-1]
        assert actual == expected
        assert repr(gate._last_key) == repr(last)


@pytest.mark.parametrize("values,expected", [([1, None], None), ([None, 1], "乱序"),
    ([None, None], "重复"), ([1, 1], "重复"), ([2, 1], "乱序")])
@pytest.mark.parametrize("batch_size", [1, 2])
def test_nulls_last_duplicates_and_cross_batch_order(values, expected, batch_size):
    table = pa.table({"event": [date(2024, 1, 2)] * 2, "entity": pa.array(values, type=pa.int64()), "value": [1., 2.]})
    plan = layout_plan(table)
    plan = replace(plan, query=replace(plan.query, budget=replace(plan.query.budget, batch_size=batch_size)))
    if expected:
        with pytest.raises(QualityGateError, match=expected):
            validate_table(plan, table)
    else:
        validate_table(plan, table)


@pytest.mark.parametrize("zone", ["Asia/Shanghai", "America/New_York", "UTC", "+08:00", "-05:30"])
def test_daily_range_uses_local_calendar_date(zone):
    timezone = datetime.strptime(zone, "%z").tzinfo if zone.startswith(("+", "-")) else ZoneInfo(zone)
    events = [datetime(2024, 1, 2, 0, 1, tzinfo=timezone), datetime(2024, 1, 2, 23, 59, tzinfo=timezone)]
    table = pa.table({"event": pa.array(events, type=pa.timestamp("us", tz=zone)), "entity": [1, 2], "value": [1., 2.]})
    plan = layout_plan(table)
    plan = replace(plan, query=replace(plan.query, time_range=DateRangeV1(date(2024, 1, 2), date(2024, 1, 2))))
    validate_table(plan, table)
    previous = table.set_column(0, "event", pa.array([datetime(2024, 1, 1, 23, 59, tzinfo=timezone), events[1]], type=table.schema.field("event").type))
    with pytest.raises(QualityGateError, match="PIT 时间越界"):
        validate_table(plan, previous)
    following = table.set_column(0, "event", pa.array(
        [events[0], datetime(2024, 1, 3, tzinfo=timezone)], type=table.schema.field("event").type))
    with pytest.raises(QualityGateError, match="PIT 时间越界"):
        validate_table(plan, following)


@pytest.mark.parametrize("events,codes,expected", [
    ([date(2025, 1, 2), date(2025, 1, 11)], ["invalid", "000001.XSHE"], "Universe 越界"),
    ([date(2025, 1, 11), date(2025, 1, 2)], ["invalid", "000001.XSHE"], "PIT 时间越界"),
    ([date(2025, 1, 2), None], ["invalid", "000001.XSHE"], "Universe 越界"),
    ([None, date(2025, 1, 2)], ["invalid", "000001.XSHE"], "PIT 时间越界"),
])
def test_first_row_error_and_temporal_before_universe(events, codes, expected):
    plan = _plan()
    plan = replace(plan, field_nullables=tuple((name, True) for name, _ in plan.field_nullables))
    table = pa.table({plan.event_time_field: pa.array(events, type=pa.date32()), plan.instrument_field: codes,
        "fld_equity_daily_close": [1., 2.]})
    with pytest.raises(QualityGateError, match=expected):
        QualityGateSession(plan).validate_batch(table.to_batches()[0])


@pytest.mark.parametrize("value,expected", [
    (datetime(2024, 1, 2, 9, 31), None),
    (datetime(2024, 1, 2, 9, 30, 59, 999999), "PIT 时间越界"),
    (datetime(2024, 1, 2, 9, 32), None),
    (datetime(2024, 1, 2, 9, 32, 0, 1), "PIT 时间越界"),
    (datetime(2024, 1, 2, 9, 35), "PIT 时间越界"),
    (None, "naive 本地墙钟"),
])
def test_minute_bounds_and_nulls(value, expected):
    plan = _minute_plan(start_at="2024-01-02T01:31:00+00:00", end_at="2024-01-02T01:35:00+00:00", as_of="2024-01-02T01:32:00+00:00")
    plan = replace(plan, field_nullables=tuple((name, True) for name, _ in plan.field_nullables))
    table = pa.table({plan.event_time_field: pa.array([value], type=pa.timestamp("us")),
        plan.instrument_field: [CODE], "fld_index_minute_close": [1.]})
    if expected:
        with pytest.raises(QualityGateError, match=expected):
            validate_table(plan, table)
    else:
        validate_table(plan, table)


def test_minute_contract_and_timezone_type_errors_remain():
    plan = _minute_plan()
    table = pa.table({plan.event_time_field: pa.array([datetime(2024, 1, 2, 9, 31)], type=pa.timestamp("us", tz="Asia/Shanghai")),
        plan.instrument_field: [CODE], "fld_index_minute_close": [1.]})
    with pytest.raises(QualityGateError, match="naive 本地墙钟"):
        QualityGateSession(plan)._validate_temporal_and_keys(table.to_batches()[0])
    with pytest.raises(QualityGateError, match="标准化合同"):
        QualityGateSession(replace(plan, minute_timestamp_role="open"))._validate_temporal_and_keys(table.to_batches()[0])
    empty = table.slice(0, 0)
    empty_batch = pa.RecordBatch.from_arrays([pa.array([], type=field.type) for field in empty.schema], schema=empty.schema)
    QualityGateSession(replace(plan, minute_timestamp_role="open"))._validate_temporal_and_keys(empty_batch)


@pytest.mark.parametrize("batch_size", [1, 2, 10])
def test_temporal_source_keeps_all_versions_and_strict_order(tmp_path, batch_size):
    table = pa.table({"entity": [1, 1, 1, 2], "event": [date(2024, 1, 2)] * 4,
        "available": [date(2024, 1, 3), date(2024, 1, 4), None, date(2024, 1, 3)], "value": [1., 2., 3., 4.]})
    plan = layout_plan(table, temporal=True)
    assert read_table(publish(tmp_path/"valid", table, plan, batch_size)).equals(table)
    gate = QualityGateSession(plan, temporal_source=True)
    gate.validate_batch(table.slice(0, 2).to_batches()[0])
    with pytest.raises(QualityGateError, match="重复"):
        gate.validate_batch(table.slice(1, 1).to_batches()[0])
    gate = QualityGateSession(plan, temporal_source=True)
    gate.validate_batch(table.slice(0, 2).to_batches()[0])
    with pytest.raises(QualityGateError, match="乱序"):
        gate.validate_batch(table.slice(0, 1).to_batches()[0])
