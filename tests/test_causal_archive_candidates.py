"""因果会话以时间范围选实际文件，保持顺序、PIT及有界句柄。"""
from dataclasses import replace
from datetime import date
from types import SimpleNamespace as NS

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform.causal_time import CausalTimeContractError
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal_worker import CausalArchiveReaders
from research_pipeline.runtime.project_table_input import ProjectTableInput
from test_causal_archive_window import _run
from test_project_causal_daily import _daily


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import duckdb
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: pytest.fail("本组测试禁止数据库连接"))


def write(path, days, values, *, statistics=True):
    pq.write_table(pa.table({"date": days, "value": values}), path,
                   row_group_size=1, write_statistics=statistics)
    return path


def source_and_item(start, end):
    source = NS(observation_column="date", daily_time={"timezone": "Asia/Shanghai"})
    item = NS(window_start=pd.Timestamp(start), window_end=pd.Timestamp(end))
    return source, item


def test_nonmonthly_names_cross_month_groups_keep_file_and_row_order(tmp_path):
    # 文件顺序和日期顺序可以不同；索引不能自行排序或依赖分区路径。
    paths = [write(tmp_path / "second.data", [date(2024, 2, 1), date(2024, 2, 2)], [21., 22.]),
             write(tmp_path / "mixed.data", [date(2024, 1, 31), date(2024, 2, 1)], [31., 11.]),
             write(tmp_path / "outside.data", [date(2024, 3, 1)], [99.])]
    source, item = source_and_item("2024-01-31T15:00:00+08:00", "2024-02-01T15:00:00+08:00")
    readers = CausalArchiveReaders()
    try:
        actual = list(readers.candidates(paths, source, ["2024-01", "2024-02"], "Asia/Shanghai", item))
        assert actual == [(paths[0], [0]), (paths[1], [0, 1])]
        frames = [readers.open(path)[0].read_row_groups(groups) for path, groups in actual]
        table = pa.concat_tables(frames)
        assert table.schema == pa.schema([("date", pa.date32()), ("value", pa.float64())])
        assert table["value"].to_pylist() == [21., 31., 11.]
    finally:
        readers.close()


def test_unknown_statistics_are_read_conservatively(tmp_path):
    path = write(tmp_path / "unknown.parquet", [date(2024, 3, 1)], [9.], statistics=False)
    source, item = source_and_item("2024-01-04T15:00:00+08:00", "2024-01-05T15:00:00+08:00")
    readers = CausalArchiveReaders()
    try:
        assert list(readers.candidates([path], source, ["2024-01"], "Asia/Shanghai", item)) == [(path, [0])]
    finally:
        readers.close()


def test_full_causal_read_keeps_next_session_visibility_and_facts(tmp_path):
    paths = [write(tmp_path / "a.parquet", [date(2024, 1, 4), date(2024, 1, 5)], [4., 5.]),
             write(tmp_path / "b.parquet", [date(2024, 1, 8), date(2024, 1, 9)], [8., 9.]),
             write(tmp_path / "c.parquet", [date(2024, 2, 1)], [99.])]
    source = ProjectTableInput(port="bars", artifact_type="data.columnar-bundle.v1", source_identity="fixed",
        source_root=tmp_path, files=tuple({"relative_path": p.name, "byte_size": p.stat().st_size} for p in paths),
        homogeneous_parquet=False)
    readers = CausalArchiveReaders()
    try:
        for decision in ("2024-01-08T09:29:59+08:00", "2024-01-08T09:30:00+08:00"):
            plan = parse_causal_plan(_daily(decision=decision))
            assert _run(source, plan, readers) == _run(source, plan)
    finally:
        readers.close()


def test_warm_batch_opens_only_candidates_and_keeps_eight_handle_limit(tmp_path, monkeypatch):
    paths = [write(tmp_path / f"opaque-{i}.parquet", [date(2024, i + 1, 4)], [float(i)]) for i in range(12)]
    source, item = source_and_item("2024-01-04T15:00:00+08:00", "2024-01-05T15:00:00+08:00")
    import research_pipeline.runtime.project_causal_worker as worker
    original = worker.pq.ParquetFile
    opened = []
    def record(path, *args, **kwargs):
        opened.append(str(path))
        return original(path, *args, **kwargs)
    monkeypatch.setattr(worker.pq, "ParquetFile", record)
    readers = CausalArchiveReaders()
    try:
        for _ in range(2):
            candidates = list(readers.candidates(paths, source, ["2024-01"], "Asia/Shanghai", item))
            for path, groups in candidates:
                readers.open(path)[0].read_row_groups(groups)
            assert len(readers._files) <= 8
            if len(opened) == 13:
                first_count = len(opened)
        assert len(opened) == first_count == 13
        assert candidates == [(paths[0], [0])]
    finally:
        readers.close()
    assert not readers._files and not readers._candidate_indexes


@pytest.mark.parametrize("candidate", [True, False])
def test_index_rejects_actual_file_change_including_excluded_file(tmp_path, candidate):
    path = write(tmp_path / "source.parquet", [date(2024, 1 if candidate else 2, 4)], [1.])
    source, item = source_and_item("2024-01-04T15:00:00+08:00", "2024-01-05T15:00:00+08:00")
    readers = CausalArchiveReaders()
    try:
        list(readers.candidates([path], source, ["2024-01"], "Asia/Shanghai", item))
        write(path, [date(2024, 1, 4)], [2.])
        with pytest.raises(CausalTimeContractError, match="来源发生变化"):
            list(readers.candidates([path], source, ["2024-01"], "Asia/Shanghai", item))
    finally:
        readers.close()


def test_timestamp_month_filter_uses_source_timezone(tmp_path):
    path = tmp_path / "utc-named-file.parquet"
    times = pd.to_datetime(["2024-02-01T00:00:00+08:00", "2024-03-01T00:00:00+08:00"])
    pq.write_table(pa.table({"date": times, "value": [1., 2.]}), path, row_group_size=1)
    source = NS(observation_column="date", daily_time=None)
    item = NS(window_start=pd.Timestamp("2024-02-01T00:00:00+08:00"),
              window_end=pd.Timestamp("2024-02-01T00:01:00+08:00"))
    readers = CausalArchiveReaders()
    try:
        assert list(readers.candidates([path], source, ["2024-02"], "Asia/Shanghai", item)) == [(path, [0])]
    finally:
        readers.close()
