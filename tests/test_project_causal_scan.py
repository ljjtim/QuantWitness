"""按来源月份裁剪行组，保留时区边界与未知统计的完整读取。"""
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform.project_causal_contract import CausalWorkItem
from research_pipeline.runtime.project_causal_worker import _source_window_row_groups


def _groups(parquet, source, partition_ids, timezone):
    source.port = "bars"
    item = CausalWorkItem((), pd.Timestamp("2100-01-01T00:00:00Z"),
                          pd.Timestamp("1900-01-01T00:00:00Z"), pd.Timestamp("2100-01-01T00:00:00Z"),
                          {"bars": tuple(partition_ids)})
    return _source_window_row_groups(parquet, source, partition_ids, timezone, item)


@pytest.mark.parametrize("statistics", [True, False])
def test_month_pruning_preserves_selected_records(tmp_path, statistics):
    table = pa.table({"obs": [date(2024, month, day) for month in (1, 2, 3) for day in (1, 2)],
                      "value": list(range(6))})
    path = tmp_path / "input.parquet"
    pq.write_table(table, path, row_group_size=2, write_statistics=statistics)
    source = SimpleNamespace(observation_column="obs", daily_time={"rule": "next_session_open", "timezone": "Asia/Shanghai"})
    with pq.ParquetFile(path) as parquet:
        groups = _groups(parquet, source, ["2024-02"], "Asia/Shanghai")
        assert groups == ([1] if statistics else [0, 1, 2])
        scanned = parquet.read_row_groups(groups).to_pylist()
        assert [r for r in scanned if r["obs"].month == 2] == table.to_pylist()[2:4]


def test_timezone_month_boundary_is_not_skipped(tmp_path):
    times = pd.to_datetime(["2024-01-31T16:30:00Z", "2024-02-29T16:30:00Z"])
    path = tmp_path / "input.parquet"
    pq.write_table(pa.table({"obs": times}), path, row_group_size=1)
    source = SimpleNamespace(observation_column="obs", daily_time=None)
    with pq.ParquetFile(path) as parquet:
        assert _groups(parquet, source, ["2024-02"], "Asia/Shanghai") == [0]
        assert _groups(parquet, source, ["2024-01"], "UTC") == [0]


def test_unknown_or_null_time_is_left_for_existing_validation(tmp_path):
    path = tmp_path / "input.parquet"
    pq.write_table(pa.table({"obs": pa.array([None, date(2024, 1, 1)], type=pa.date32())}), path)
    source = SimpleNamespace(observation_column="obs", daily_time={"rule": "next_session_open", "timezone": "Asia/Shanghai"})
    with pq.ParquetFile(path) as parquet:
        assert _groups(parquet, source, ["2024-02"], None) == [0]


def test_spanning_row_group_and_empty_match(tmp_path):
    path = tmp_path / "input.parquet"
    pq.write_table(pa.table({"obs": [date(2024, 1, 1), date(2024, 3, 1)]}), path)
    source = SimpleNamespace(observation_column="obs", daily_time={"rule": "next_session_open", "timezone": "Asia/Shanghai"})
    with pq.ParquetFile(path) as parquet:
        assert _groups(parquet, source, ["2024-02"], None) == [0]
        assert _groups(parquet, source, ["2024-04"], None) == []



def test_high_budget_preserves_existing_worker_key_boundaries(tmp_path, monkeypatch):
    """扩大内存不改变公开扩展可观察到的8192键调用集合。"""
    import test_project_causal_service as service_tests
    from research_pipeline.runtime.contracts import ResourceBudget

    original = service_tests.BUDGET
    monkeypatch.setattr(service_tests, "BUDGET", ResourceBudget(
        8 * 1024**3, original.cpu_slots, original.temp_bytes, original.wall_seconds))
    service_tests.test_runtime_causal_node_uses_real_snapshot_and_bounded_key_batches(
        tmp_path, "feature", False, "ok", monkeypatch)


@pytest.mark.parametrize("timezone,expected", [("Asia/Shanghai", [0]), ("UTC", [1])])
def test_worker_month_filter_uses_source_timezone_and_keeps_original_columns(tmp_path, timezone, expected):
    from research_pipeline.extensions import ProjectOperatorContext
    from research_pipeline.runtime.project_causal_worker import run_causal_entry
    from research_pipeline.runtime.project_table_input import ProjectTableInput
    from test_project_causal_core import _payload

    values = pd.to_datetime(["2024-01-31T16:30:00Z", "2024-02-29T16:30:00Z"])
    path = tmp_path / "input.parquet"
    table = pa.table({"obs": values, "available": values, "value": [0, 1]})
    pq.write_table(table, path, write_statistics=False)
    original = ProjectTableInput(
        port="bars", artifact_type="data.columnar.v1", source_identity="frozen",
        source_root=tmp_path,
        files=({"relative_path": path.name, "byte_size": path.stat().st_size},))
    payload = _payload()
    payload["work_items"][0].update(
        decision_time="2024-03-02T00:00:00+00:00", window_start="2024-01-01T00:00:00+00:00",
        window_end="2024-03-02T00:00:00+00:00", source_partitions={"bars": ["2024-02"]})
    context = ProjectOperatorContext("fixture", "run", "node", "attempt",
                                     "2024-03-02T00:00:00+00:00", 0, {"causal_plan": payload})

    def entry(context, inputs, output_root):
        delivered = pa.Table.from_batches(list(inputs[0].iter_batches(columns=["value", "obs"])))
        assert delivered["value"].to_pylist() == expected
        assert delivered.schema.field("obs").type == table.schema.field("obs").type
        return ()

    _, facts = run_causal_entry(entry, context, (original,), None, {
        "plan": payload, "inherited_lineage": [], "source_timezones": {"bars": timezone},
        "partition_identities": {"bars": {"2024-02": ["frozen"]}}})
    assert facts["lineage"][0]["partition_id"] == "2024-02"
