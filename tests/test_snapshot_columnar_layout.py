"""快照月份布局与事件范围使用列运算并保持原始顺序。"""

from datetime import date, datetime

import pyarrow as pa
import pytest

from research_pipeline.data_plane import snapshots
from research_pipeline.data_plane.errors import QualityGateError, SnapshotIntegrityError
from test_snapshot_layout import layout_plan, layout_table, publish
from test_query_ir_time_ranges import CODE, _minute_plan


@pytest.mark.parametrize("arrow_type", [pa.date32(), pa.timestamp("us")])
@pytest.mark.parametrize("chunk_size", [1, 3, 9])
def test_month_groups_preserve_year_and_source_order(arrow_type, chunk_size):
    values = [datetime(2025, 1, 2), datetime(2024, 12, 30), datetime(2025, 1, 1),
              datetime(2024, 1, 2), datetime(2024, 12, 1), datetime(2025, 12, 31)]
    expected = {}
    for index, value in enumerate(values):
        expected.setdefault((value.year, value.month), []).append(index)
    column = pa.chunked_array([
        pa.array(values[start:start + chunk_size], type=arrow_type)
        for start in range(0, len(values), chunk_size)
    ])
    actual = {key: indices.to_pylist() for key, indices in snapshots._month_groups(column)}
    assert list(actual) == sorted(expected)
    assert actual == expected


@pytest.mark.parametrize("arrow_type", [pa.date32(), pa.timestamp("us")])
def test_single_month_uses_original_rows(arrow_type):
    values = [datetime(2024, 12, 31), datetime(2024, 12, 1)]
    assert list(snapshots._month_groups(pa.array(values, type=arrow_type))) == [((2024, 12), None)]


@pytest.mark.parametrize("batch_size", [1, 2])
def test_minute_event_bounds_keep_local_timezone(tmp_path, batch_size):
    plan = _minute_plan()
    table = pa.table({
        "fld_index_minute_dt": pa.array([datetime(2024, 1, 2, 9, 31), datetime(2024, 1, 2, 9, 32)], type=pa.timestamp("us")),
        "fld_index_minute_code": [CODE, CODE],
        "fld_index_minute_close": [10., 11.],
    })
    path = publish(tmp_path, table, plan, batch_size)
    manifest = snapshots.verify_parquet_snapshot(path)
    assert manifest["event_min"] == "2024-01-02T09:31:00.000000+08:00"
    assert manifest["event_max"] == "2024-01-02T09:32:00.000000+08:00"


@pytest.mark.parametrize("fault", ["null", "future", "out_of_order"])
def test_range_aggregation_keeps_quality_rejection(tmp_path, fault):
    table = layout_table(3, months=1)
    plan = layout_plan(table)
    if fault == "null":
        table = table.set_column(0, "event", pa.array([date(2020, 1, 2), None, date(2020, 1, 2)], type=pa.date32()))
    elif fault == "future":
        table = table.set_column(0, "event", pa.array([date(2099, 1, 2)] * 3, type=pa.date32()))
    else:
        table = table.take(pa.array([1, 0, 2]))
    with pytest.raises(QualityGateError):
        publish(tmp_path, table, plan, 2)
    assert not list(tmp_path.rglob("COMMITTED"))


def test_independent_load_still_rejects_changed_partition(tmp_path):
    table = layout_table(10, months=2)
    path = publish(tmp_path, table, layout_plan(table), 3)
    manifest = snapshots.verify_parquet_snapshot(path)
    partition = path / manifest["files"][0]["relative_path"]
    with partition.open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(SnapshotIntegrityError, match="文件损坏"):
        snapshots.verify_parquet_snapshot(path)


@pytest.mark.parametrize("zone", ["+08:00", "-05:30"])
@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
@pytest.mark.parametrize("chunk_size", [1, 3])
def test_fixed_offset_month_groups_keep_local_month_values_and_row_order(zone, unit, chunk_size):
    timezone = datetime.strptime(zone, "%z").tzinfo
    values = [datetime(2024, 2, 1, 0, 15, tzinfo=timezone),
              datetime(2024, 1, 31, 23, 45, tzinfo=timezone),
              datetime(2024, 2, 1, 0, 30, tzinfo=timezone),
              datetime(2023, 12, 31, 23, 45, tzinfo=timezone),
              datetime(2024, 1, 1, 0, 15, tzinfo=timezone)]
    arrow_type = pa.timestamp(unit, tz=zone)
    column = pa.chunked_array([
        pa.array(values[start:start + chunk_size], type=arrow_type)
        for start in range(0, len(values), chunk_size)
    ])
    original_instants = column.cast(pa.int64()).to_pylist()
    expected = {(2023, 12): [3], (2024, 1): [1, 4], (2024, 2): [0, 2]}
    groups = list(snapshots._month_groups(column))
    assert [key for key, _ in groups] == list(expected)
    for key, indices in groups:
        assert indices.to_pylist() == expected[key]
        assert column.take(indices).to_pylist() == [values[index] for index in expected[key]]
    assert column.type == arrow_type
    assert column.cast(pa.int64()).to_pylist() == original_instants
    assert column.to_pylist() == values
    same_month = column.take(pa.array([1, 4]))
    assert list(snapshots._month_groups(same_month)) == [((2024, 1), None)]
    assert same_month.to_pylist() == [values[1], values[4]]
