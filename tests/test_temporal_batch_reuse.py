"""公司行动批内单次扫描与正式时态选择差分，不连接数据库。"""
from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime
from types import SimpleNamespace

import pyarrow as pa
import pytest

from research_pipeline.data_plane import DatasetFilter, FilterOperator, FilterPredicate
from research_pipeline.data_plane.dataset_files import (
    VerifiedDataset, _filter_expression, read_temporal_batch,
)
from research_pipeline.data_plane.errors import SnapshotIntegrityError
from research_pipeline.runtime.adapters import minute_adjustment as adapter
from test_minute_adjustment_multi import (
    ACTION_ID, CODES, TZ, _action, _case, _snapshot,
)
from test_temporal_query_selection_regressions import (
    PROFIT, _artifact_rows, _forecast_plan, _forecast_rows,
)
from test_direct_sources import _source, _table


@pytest.fixture(autouse=True)
def forbid_database(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("本测试禁止数据库连接")
    monkeypatch.setattr("duckdb.connect", forbidden)


class HistoricalDataset:
    iter_batches_at = VerifiedDataset.iter_batches_at
    iter_temporal_fact_batches = VerifiedDataset.iter_temporal_fact_batches
    _record_batch = VerifiedDataset._record_batch

    def __init__(self, plan, table):
        self.manifest = {"temporal_source": True, "admitted_plan_hash": plan.plan_hash}
        self.schema = table.schema
        self.max_batch_rows = 8192
        self.max_batch_bytes = 1024 * 1024
        self.table = table
        self.scans = []

    def _iter_ordered_file_batches(self, *, columns, filters, allowed_columns, batch_size):
        import pyarrow.dataset as ds
        self.scans.append(filters)
        yield from ds.dataset(self.table).scanner(
            columns=list(columns),
            filter=_filter_expression(filters, allowed_columns=allowed_columns, schema=self.schema),
            batch_size=batch_size, use_threads=False,
        ).to_batches()


@pytest.mark.parametrize("query_predicate", [False, True])
@pytest.mark.parametrize("limit", [None, 1])
def test_many_selection_times_scan_once_and_match_original(query_predicate, limit):
    plan = _forecast_plan(
        filters=((FilterPredicate(PROFIT, FilterOperator.RANGE, (1, 100)),)
                 if query_predicate else ()), limit=limit,
    )
    # 源截止在25日修订前；之后的消费时点也不能取得这条未来版本。
    plan = replace(plan, query=replace(plan.query, as_of="2025-01-20"))
    table = _table(plan)
    source = HistoricalDataset(plan, table)
    held = read_temporal_batch(source, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)
    outputs = []
    for cutoff in ("2025-01-04T16:00:00+08:00", "2025-01-10T16:00:00+08:00", "2025-01-30T16:00:00+08:00"):
        filters = (DatasetFilter(PROFIT, "gt", 0),)
        actual = _artifact_rows(held, plan, cutoff=cutoff, filters=filters)
        expected = _artifact_rows(HistoricalDataset(plan, table), plan, cutoff=cutoff, filters=filters)
        assert actual == expected
        outputs.append(actual)
    assert len(source.scans) == 1
    assert len(outputs[0]) == 1
    assert outputs[1:] == [[], []]


def test_batch_rejects_budget_and_unsafe_early_predicate():
    plan = _forecast_plan()
    source = HistoricalDataset(plan, _table(plan))
    with pytest.raises(SnapshotIntegrityError, match="内存预算"):
        read_temporal_batch(source, plan=plan, filters=(), max_bytes=1, batch_size=1)
    source.scans.clear()
    held = read_temporal_batch(source, plan=plan, filters=(DatasetFilter(PROFIT, "gt", 0),),
                              max_bytes=1024 * 1024, batch_size=1)
    assert source.scans == [()]
    assert _artifact_rows(held, plan, filters=(DatasetFilter(PROFIT, "gt", 0),)) == []


def test_direct_source_is_read_once_and_keeps_original_selection(tmp_path, monkeypatch):
    plan, table, _, _, dataset, _ = _source(tmp_path, monkeypatch)
    calls = []

    class Stream:
        schema = table.schema
        def __iter__(self):
            yield from table.to_batches(max_chunksize=1)

    @contextmanager
    def source(**kwargs):
        calls.append(kwargs)
        yield Stream()

    monkeypatch.setattr(dataset, "_source", source)
    held = read_temporal_batch(dataset, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)
    for cutoff, expected in (("2025-01-04T16:00:00+08:00", 10),
                             ("2025-01-10T16:00:00+08:00", -10),
                             ("2025-01-30T16:00:00+08:00", 20)):
        assert float(_artifact_rows(held, plan, cutoff=cutoff)[0][PROFIT]) == expected
    assert len(calls) == 1


def test_snapshot_many_publications_scan_once_and_match_full_replay(tmp_path, monkeypatch):
    actions = [_action(CODES[0], 1), _action(CODES[1], 2)]
    actions[1]["fld_ca_implementation_pub_date"] = date(2024, 1, 3)
    actions[1]["fld_ca_mod_time"] = datetime(2024, 1, 3, 8)
    case = _case(tmp_path, actions=actions)
    original_dataset = adapter._columnar_request_dataset
    scans = []

    def dataset(*args):
        result = original_dataset(*args)
        if args[1] == ACTION_ID:
            resolved = result[0]
            scan = resolved._iter_ordered_file_batches
            def counted(**kwargs):
                scans.append(kwargs)
                yield from scan(**kwargs)
            resolved._iter_ordered_file_batches = counted
        return result

    monkeypatch.setattr(adapter, "_columnar_request_dataset", dataset)
    actual, _, _ = _snapshot(case)
    assert len(scans) == 1
    def full_replay(context, request_id, **kwargs):
        source, reference, plan = kwargs["action_source"]
        result = {}
        for day, code in zip((3, 4), CODES):
            rows = _artifact_rows(
                source, plan, cutoff=datetime(2024, 1, day, 9, 15, tzinfo=TZ),
                filters=(DatasetFilter("fld_ca_code", "eq", code),),
            )
            result[code] = tuple({**row, "__revision": 1} for row in rows)
        return result, reference

    monkeypatch.setattr(adapter, "_temporal_corporate_action_rows_many", full_replay)
    expected, _, _ = _snapshot(case)
    assert actual == expected
    assert len(scans) == 3


def test_internal_fields_stay_available_but_output_remains_public():
    plan = _forecast_plan(hidden=True)
    source = HistoricalDataset(plan, _table(plan))
    assert set(plan.temporal_selection.required_scan_fields) - set(plan.query.field_ids)
    held = read_temporal_batch(source, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)
    actual = _artifact_rows(held, plan)
    assert actual == _artifact_rows(HistoricalDataset(plan, _table(plan)), plan)
    assert all(set(row) == set(plan.query.field_ids) for row in actual)


def test_single_record_batch_byte_limit_is_checked():
    plan = _forecast_plan()
    source = HistoricalDataset(plan, _table(plan))
    source.max_batch_bytes = 1
    with pytest.raises(SnapshotIntegrityError, match="RecordBatch"):
        read_temporal_batch(source, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)


def test_batch_binding_and_in_memory_batch_limits_stay_enforced():
    plan = _forecast_plan()
    source = HistoricalDataset(plan, _table(plan))
    source.manifest["admitted_plan_hash"] = "0" * 64
    with pytest.raises(SnapshotIntegrityError, match="admitted plan"):
        read_temporal_batch(source, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)
    source.manifest["admitted_plan_hash"] = plan.plan_hash
    held = read_temporal_batch(source, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)
    held.max_batch_bytes = 1
    with pytest.raises(SnapshotIntegrityError, match="RecordBatch"):
        _artifact_rows(held, plan)


def test_stock_internal_columns_are_read_without_expanding_public_output(tmp_path):
    case = _case(tmp_path)
    dataset, _, plan = adapter._columnar_request_dataset(case.context, ACTION_ID)
    hidden = ("fld_ca_add_time", "fld_ca_mod_time")
    query = replace(plan.query, field_ids=tuple(field for field in plan.query.field_ids if field not in hidden))
    plan = replace(plan, query=query, temporal_selection=replace(
        plan.temporal_selection, public_projection=query.field_ids))
    batches = list(dataset._iter_ordered_file_batches(
        columns=plan.temporal_selection.required_scan_fields, filters=(),
        allowed_columns=plan.temporal_selection.required_scan_fields, batch_size=8192,
    ))
    source = HistoricalDataset(plan, pa.Table.from_batches(batches))
    held = read_temporal_batch(source, plan=plan, filters=(), max_bytes=1024 * 1024, batch_size=1)
    rows = _artifact_rows(held, plan, cutoff="2024-01-05T15:01:00+08:00")
    assert rows and all(not set(hidden) & set(row) for row in rows)
    assert set(hidden) <= set(held.schema.names)
