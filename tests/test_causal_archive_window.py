"""归档按冻结窗口裁剪和会话句柄复用，不连接数据库。"""
from dataclasses import replace
from datetime import date
from types import SimpleNamespace as NS

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.extensions import ProjectOperatorContext
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal_worker import (
    CausalArchiveReaders, run_causal_entry, _source_window_row_groups,
)
from research_pipeline.runtime.project_table_input import ProjectTableInput
from test_project_causal_daily import _daily


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import duckdb
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: pytest.fail("本组测试禁止数据库连接"))


def _input(root, *, statistics=True):
    root.mkdir(parents=True, exist_ok=True)
    path = root / "source.parquet"
    table = pa.table({"date": [date(2024, 1, day) for day in (4, 5, 8, 9)], "value": [4., 5., 8., 9.]})
    pq.write_table(table, path, row_group_size=1, write_statistics=statistics)
    return ProjectTableInput(port="bars", artifact_type="data.columnar-bundle.v1", source_identity="fixed",
        source_root=root, files=({"relative_path": path.name, "byte_size": path.stat().st_size},),
        homogeneous_parquet=False)


def _run(source, plan, readers=None):
    received = []

    def entry(context, inputs, output):
        received.extend(value for batch in inputs[0].iter_batches(columns=("value",))
                        for value in batch["value"].to_pylist())
        return ()

    context = ProjectOperatorContext("fixture", "run", "node", "attempt", "2024-02-01T00:00:00+08:00", 0,
        {"causal_plan": plan.to_dict()})
    _, facts = run_causal_entry(entry, context, (source,), None, {
        "plan": plan.to_dict(), "inherited_lineage": [], "source_timezones": {"bars": "Asia/Shanghai"},
        "partition_identities": {"bars": {"2024-01": ["fixed"]}}}, archive_readers=readers)
    return received, facts


@pytest.mark.parametrize("statistics", [True, False])
@pytest.mark.parametrize("decision,expected", [
    ("2024-01-08T09:29:59+08:00", [4.]), ("2024-01-08T09:30:00+08:00", [4., 5.])])
def test_archive_next_session_visibility_is_unchanged(tmp_path, statistics, decision, expected):
    source = _input(tmp_path, statistics=statistics)
    plan = parse_causal_plan(_daily(decision=decision))
    plain = _run(source, plan)
    readers = CausalArchiveReaders()
    try:
        assert _run(source, plan, readers) == plain
    finally:
        readers.close()
    assert plain[0] == expected


def test_session_reuses_handle_but_rebuilds_window_and_trace(tmp_path, monkeypatch):
    source = _input(tmp_path)
    import research_pipeline.runtime.project_causal_worker as worker
    opened = []
    original = worker.pq.ParquetFile

    def record(*args, **kwargs):
        opened.append(str(args[0]))
        return original(*args, **kwargs)

    monkeypatch.setattr(worker.pq, "ParquetFile", record)
    readers = CausalArchiveReaders()
    try:
        first = _run(source, parse_causal_plan(_daily(decision="2024-01-08T09:29:59+08:00")), readers)
        second = _run(source, parse_causal_plan(_daily()), readers)
        assert first[0] == [4.] and second[0] == [4., 5.]
        assert first[1] != second[1]
        assert len(opened) == 1
    finally:
        readers.close()
    assert not readers._files


def test_session_verifies_snapshot_once_and_rejects_file_changes(tmp_path, monkeypatch):
    from research_pipeline.data_plane import ArtifactResolver, build_dataset_artifact_ref
    from research_pipeline.data_plane.verification_lifecycle import activate_artifact_verification
    from research_pipeline.platform.causal_time import CausalTimeContractError
    from test_dataset_artifacts import _snapshot

    snapshot = _snapshot(tmp_path)
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    from research_pipeline.data_plane import snapshots
    calls = []
    original = snapshots._verify_parquet_snapshot_uncached

    def verify(path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(snapshots, "_verify_parquet_snapshot_uncached", verify)
    readers = CausalArchiveReaders()
    results = []
    for _day in range(2):
        with activate_artifact_verification(readers.verification):
            dataset = ArtifactResolver(tmp_path).resolve(reference)
            results.append([batch.to_pydict() for batch in dataset.iter_batches(
                columns=("fld_equity_daily_code",), batch_size=1)])
    assert results[0] == results[1]
    assert len(calls) == 1
    source = tmp_path / reference.relative_path / reference.partitions[0]
    source.write_bytes(source.read_bytes() + b"changed")
    with activate_artifact_verification(readers.verification):
        with pytest.raises(CausalTimeContractError, match="来源发生变化"):
            ArtifactResolver(tmp_path).resolve(reference)


@pytest.mark.parametrize("daily", [False, True])
def test_window_prunes_inside_month_and_retains_unknown_groups(tmp_path, daily):
    path = tmp_path / "source.parquet"
    values = [date(2024, 1, day) for day in range(1, 21)] if daily else pd.date_range(
        "2024-01-01T09:00:00+08:00", periods=20, freq="D")
    pq.write_table(pa.table({"obs": values}), path, row_group_size=1)
    source = NS(observation_column="obs", daily_time={"timezone": "Asia/Shanghai"} if daily else None)
    item = NS(window_start=pd.Timestamp("2024-01-08T10:00:00+08:00"),
              window_end=pd.Timestamp("2024-01-10T10:00:00+08:00"))
    with pq.ParquetFile(path) as parquet:
        groups = _source_window_row_groups(parquet, source, ["2024-01"], "Asia/Shanghai", item)
    assert groups == ([7, 8, 9] if daily else [8, 9])
    pq.write_table(pa.table({"obs": values}), path, row_group_size=1, write_statistics=False)
    with pq.ParquetFile(path) as parquet:
        assert _source_window_row_groups(parquet, source, ["2024-01"], "Asia/Shanghai", item) == list(range(20))


def test_archive_reader_bound_closes_evicted_files(tmp_path):
    readers = CausalArchiveReaders(max_open_files=2)
    objects = []
    for index in range(3):
        path = tmp_path / f"{index}.parquet"
        pq.write_table(pa.table({"value": [index]}), path)
        objects.append(readers.open(path)[0])
    assert len(readers._files) == 2
    assert objects[0].closed
    readers.close()
    assert all(reader.closed for reader in objects)


def test_timestamp_footer_utc_month_uses_approved_source_timezone(tmp_path):
    path = tmp_path / "source.parquet"
    values = pd.to_datetime(["2024-02-01T00:00:00+08:00", "2024-03-01T00:00:00+08:00"])
    pq.write_table(pa.table({"obs": values}), path, row_group_size=1)
    source = NS(observation_column="obs", daily_time=None)
    item = NS(window_start=pd.Timestamp("2024-02-01T00:00:00+08:00"),
              window_end=pd.Timestamp("2024-02-01T00:01:00+08:00"))
    with pq.ParquetFile(path) as reader:
        assert pd.Timestamp(reader.metadata.row_group(0).column(0).statistics.min).month == 1
        assert _source_window_row_groups(reader, source, ["2024-02"], "Asia/Shanghai", item) == [0]


def test_daily_time_rejects_timezone_timestamp_at_formal_admission():
    from research_pipeline.packages.models import ResearchPackageError
    from research_pipeline.packages.project_causal_admission import validate_project_causal_admitted_sources
    from test_project_causal_daily import _daily_admitted
    from test_project_causal_admission import _recipe

    admitted = _daily_admitted()
    types = (("date", "timestamp[us, tz=Asia/Shanghai]"), ("value", "float64"))
    admitted = replace(admitted, field_types=types,
        temporal_selection=replace(admitted.temporal_selection, field_types=types))
    with pytest.raises(ResearchPackageError, match="必须是已准入 date 列"):
        validate_project_causal_admitted_sources(_recipe(_daily()), {"prices": admitted})
