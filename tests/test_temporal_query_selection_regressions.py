from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
import time

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pytest

from research_pipeline.catalog import CompiledCatalog, DriftAttestation, PolicyContract
from research_pipeline.catalog.discovery import ObjectExecutionEvidence
from research_pipeline.data_plane import (
    ArtifactResolver, DataPlaneExecutionBudget, DatasetFilter, DateRangeV1,
    DuckDBColumnarProvider, FilterOperator, FilterPredicate, ProviderExecutionError,
    QueryBudget, QueryIR, QueryPurpose, SortKey, UniverseSelection, admit_query,
    build_dataset_artifact_ref, build_logical_snapshot, publish_parquet_snapshot,
)
from research_pipeline.data_plane.errors import QueryIRInvalidError
from research_pipeline.data_plane.execution_budget import projected_row_width_upper
from research_pipeline.data_plane.execution_estimate import build_execution_estimate
from research_pipeline.data_plane.providers.sql import (
    compile_duckdb_query, compile_duckdb_scope_statistics,
)
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
from research_pipeline.data_plane.snapshot_layout import PhysicalSnapshotPolicy
from research_pipeline.data_plane.temporal import (
    EffectiveIntervalSelector, RevisionSelector, SelectionClock,
    TemporalSelectionPlan, VisibilityFilter,
)
from research_pipeline.platform import typed_canonical_hash
from test_dataset_artifacts import _snapshot


PREFIX = "fld_profit_forecast_"
PROFIT = PREFIX + "profit_min"
CUTOFF = "2025-01-10T16:00:00+08:00"


def _forecast_plan(*, filters=(), limit=None, hidden=False, max_rows=100):
    catalog = load_synthetic_compiled_catalog()
    dataset = catalog.datasets["cn_finance.profit_forecast_event"]
    binding = next(item for item in catalog.bindings.values()
                   if item["dataset_id"] == dataset["dataset_id"])
    policy = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash, binding["binding_id"], binding["source_profile"],
        binding["environment"], binding["expected_schema_revision"],
        binding["expected_schema_revision"], policy.content_hash, True,
    )
    fields = tuple(dataset["primary_key"]) + (() if hidden else (PROFIT,))
    query = QueryIR(
        dataset["dataset_id"], dataset["dataset_version"], fields,
        QueryPurpose.FEATURE, DateRangeV1(date(2025, 1, 1), date(2025, 1, 10)),
        UniverseSelection(("000001.XSHE", "600000.XSHG")), filters,
        tuple(SortKey(field) for field in dataset["primary_key"]),
        QueryBudget(max_rows, 1_000_000, 1), limit=limit, as_of="2025-01-31",
    )
    return admit_query(query, catalog=catalog, binding=binding, attestation=attestation)


def _forecast_rows(values=(10, -10, 20), *, code="000001.XSHE", type_id=2):
    return [
        {"code": code, "pub_date": date(2025, 1, 2), "end_date": date(2024, 12, 31),
         "type_id": type_id, "profit_min": Decimal(value),
         "modTime": datetime(2025, 1, day, 9)}
        for day, value in zip((3, 5, 25), values)
    ]


def _sql_table(plan, rows, *, preserve=False, consumer_time=CUTOFF):
    actual = plan if preserve or not plan.temporal_selection.requires_consumer_binding else replace(
        plan, temporal_selection=plan.temporal_selection.bind_consumer_time(consumer_time),
    )
    sql, params = compile_duckdb_query(actual, preserve_temporal_facts=preserve)
    with duckdb.connect(":memory:") as connection:
        connection.register(plan.object_name, pa.Table.from_pylist(rows))
        return connection.execute(sql, params).to_arrow_table()


def _artifact(tmp_path, plan, rows):
    table = _sql_table(plan, rows, preserve=True)
    revision = SourceRevision(
        "fixture", "duckdb", (SourceFileEvidence("synthetic.duckdb", 10, 20),),
        "schema", "2025-01-31", "metadata",
    )
    logical = build_logical_snapshot(
        plan, source_revisions=(revision,), output_schema=table.schema,
        provider_version="duckdb-provider-v1", compiler_version="sql-v1",
    )
    snapshot = publish_parquet_snapshot(
        batches=table.to_batches(max_chunksize=1), schema=table.schema, plan=plan,
        logical_snapshot=logical, root=tmp_path, temporal_source=True,
    )
    return ArtifactResolver(tmp_path, max_batch_rows=2).resolve(
        build_dataset_artifact_ref(snapshot, allowed_root=tmp_path),
    )


@pytest.mark.parametrize("preserve", [False, True])
def test_registered_universe_filters_source_without_changing_temporal_selection(preserve):
    plan = _forecast_plan(
        filters=(FilterPredicate(PROFIT, FilterOperator.RANGE, (1, 100)),),
    )
    rows = (
        _forecast_rows()
        + _forecast_rows((30, 40, 50), code="600000.XSHG")
        + _forecast_rows(code="600001.XSHG")
        + _forecast_rows(code=None)
    )
    expected = _sql_table(plan, rows, preserve=preserve)
    if not preserve:
        plan = plan.bind_consumer_time(CUTOFF)
    sql, params = compile_duckdb_query(
        plan, universe_relation='quoted"universe', preserve_temporal_facts=preserve,
    )
    assert len(params) == len(compile_duckdb_query(
        plan, preserve_temporal_facts=preserve,
    )[1]) - len(plan.query.universe.instruments)
    with duckdb.connect(":memory:") as connection:
        connection.register(plan.object_name, pa.Table.from_pylist(rows))
        connection.register('quoted"universe', pa.table({
            "instrument_id": ["000001.XSHE", "600000.XSHG", "600000.XSHG"],
        }))
        actual = connection.execute(sql, params).to_arrow_table()
    assert actual.equals(expected)
    assert actual.num_rows == (6 if preserve else 1)


def _artifact_rows(dataset, plan, *, filters=(), columns=None, cutoff=CUTOFF, batch_size=1):
    return [row for batch in dataset.iter_batches_at(
        plan=plan, consumer_time=cutoff, columns=columns or plan.query.field_ids,
        filters=filters, batch_size=batch_size,
    ) for row in batch.to_pylist()]


@pytest.mark.parametrize("hidden", [False, True])
@pytest.mark.parametrize("filter_kind", ["range", "eq", "in", "is_null"])
def test_forecast_query_filter_cannot_resurrect_old_revision(tmp_path, hidden, filter_kind):
    predicates = {
        "range": FilterPredicate(PROFIT, FilterOperator.RANGE, (1, 100)),
        "eq": FilterPredicate(PROFIT, FilterOperator.EQ, (10,)),
        "in": FilterPredicate(PROFIT, FilterOperator.IN, (10, 20)),
        "is_null": FilterPredicate(PROFIT, FilterOperator.IS_NULL, (True,)),
    }
    plan = _forecast_plan(filters=(predicates[filter_kind],), hidden=hidden)
    rows = _forecast_rows()
    if filter_kind == "is_null":
        rows[0]["profit_min"] = None
    dataset = _artifact(tmp_path, plan, rows)
    assert _sql_table(plan, rows).num_rows == 0
    assert _artifact_rows(dataset, plan) == []
    assert dataset.manifest["row_count"] == 3


@pytest.mark.parametrize("cutoff, expected", [
    ("2025-01-04T16:00:00+08:00", [Decimal(10)]),
    (CUTOFF, []),
    ("2025-01-26T16:00:00+08:00", [Decimal(20)]),
])
def test_consumer_filter_uses_latest_visible_revision_across_files(tmp_path, cutoff, expected):
    plan = _forecast_plan()
    dataset = _artifact(tmp_path, plan, _forecast_rows())
    rows = _artifact_rows(dataset, plan, cutoff=cutoff,
                          filters=(DatasetFilter(PROFIT, "gt", 0),))
    assert [row[PROFIT] for row in rows] == expected
    primary_only = _artifact_rows(dataset, plan, cutoff=cutoff,
                                 columns=plan.primary_key,
                                 filters=(DatasetFilter(PROFIT, "gt", 0),))
    assert len(primary_only) == len(expected)
    assert all(tuple(row) == plan.primary_key for row in primary_only)


@pytest.mark.parametrize("limit", [None, 1, 2])
@pytest.mark.parametrize("batch_size", [1, 2])
def test_limit_follows_selection_filter_and_numeric_primary_sort(tmp_path, limit, batch_size):
    plan = _forecast_plan(filters=(FilterPredicate(PROFIT, FilterOperator.RANGE, (1, 100)),),
                          limit=limit)
    rows = [*_forecast_rows((30,), code="600000.XSHG", type_id=1),
            *_forecast_rows((40,), type_id=10), *_forecast_rows((10, -10), type_id=1),
            *_forecast_rows((50, 60), type_id=2)]
    dataset = _artifact(tmp_path, plan, rows)
    actual = _artifact_rows(dataset, plan, batch_size=batch_size)
    expected = [("000001.XSHE", 2), ("000001.XSHE", 10), ("600000.XSHG", 1)]
    if limit is not None:
        expected = expected[:limit]
    assert [(row[PREFIX + "code"], row[PREFIX + "type_id"]) for row in actual] == expected
    assert actual == _sql_table(plan, rows).to_pylist()
    assert dataset.manifest["row_count"] == 6


def _synthetic_plan(kind, *, limit=None, filters=True):
    base = _forecast_plan()
    field_types = (("entity", "int64"), ("start", "date32"), ("end", "date32"),
                   ("available", "date32"), ("revision", "date32"), ("value", "float64"),
                   ("category", "string"))
    scan = tuple(field for field, _ in field_types)
    primary = ("entity", "start", "revision")
    query = QueryIR(
        "synthetic.temporal", 1, primary, QueryPurpose.FEATURE,
        DateRangeV1(date(2025, 1, 1), date(2025, 1, 10)), UniverseSelection(snapshot_id="synthetic-scope"),
        (FilterPredicate("value", FilterOperator.RANGE, (1, 100)),) if filters else (),
        tuple(SortKey(field) for field in primary), QueryBudget(100, 1_000_000, 1),
        limit=limit, as_of="2025-01-31",
    )
    temporal = TemporalSelectionPlan(
        SelectionClock("consumer_decision_time"), "start", scan, primary, field_types,
        source_timezone="Asia/Shanghai",
        visibility_filter=VisibilityFilter("available", True),
        revision_selector=(RevisionSelector(("entity", "start"), ("revision",))
                           if kind in {"revision", "combined"} else None),
        effective_interval_selector=(EffectiveIntervalSelector(("entity",), "start", "end", True, False)
                                     if kind in {"interval", "combined"} else None),
    )
    return replace(base, query=query, object_name="synthetic_temporal",
                   columns=tuple((field, field) for field in scan), field_types=field_types,
                   field_nullables=tuple((field, True) for field in scan), primary_key=primary,
                   event_time_field="start", instrument_field=None, temporal_selection=temporal,
                   daily_availability_policy_ref=None, daily_availability_rule=None)


def _row(entity=1, start=2, end=None, available=3, revision=3, value=10.0, category="long_category"):
    return {"entity": entity, "start": date(2025, 1, start),
            "end": None if end is None else date(2025, 1, end),
            "available": date(2025, 1, available), "revision": date(2025, 1, revision),
            "value": value, "category": category}


@pytest.mark.parametrize("kind", ["visibility", "revision", "interval", "combined"])
def test_all_temporal_types_filter_before_final_limit(tmp_path, kind):
    plan = _synthetic_plan(kind, limit=1)
    rows = [_row(value=-10.0), _row(entity=2, available=20), _row(entity=10)]
    if kind in {"revision", "combined"}:
        rows.insert(0, _row(revision=2))
    if kind == "interval":
        rows.insert(0, _row(start=1, end=2, revision=2))
    dataset = _artifact(tmp_path, plan, rows)
    expected = _sql_table(plan, rows).to_pylist()
    assert [row["entity"] for row in expected] == [10]
    assert _artifact_rows(dataset, plan) == expected


@pytest.mark.parametrize("kind", ["interval", "combined"])
def test_business_filter_cannot_hide_interval_overlap(tmp_path, kind):
    plan = _synthetic_plan(kind)
    rows = [_row(), _row(start=3, revision=4, value=-10.0)]
    dataset = _artifact(tmp_path, plan, rows)
    with pytest.raises(duckdb.Error, match="区间重叠"):
        _sql_table(plan, rows)
    with pytest.raises(QueryIRInvalidError, match="区间重叠"):
        _artifact_rows(dataset, plan)


def _estimate(plan, rows, *, temp_bytes=0):
    return build_execution_estimate(
        plan, evidence=ObjectExecutionEvidence(
            object_name=plan.object_name, object_kind="physical_table",
            dependency_chain=(plan.object_name,), source_rows_upper=rows,
            expanded_rows_upper=None, variable_width_upper=(("category", 128),),
            has_json_expansion=False, has_window=False, has_order_by=True,
            query_scope_hash=typed_canonical_hash(plan.query.to_dict()),
            database_revision="a" * 64, expansion_bound_method=None,
        ), execution_budget=DataPlaneExecutionBudget(256 * 1024 * 1024, temp_bytes, 1),
    )


def test_preserved_visibility_facts_budget_full_sort_independent_of_limit():
    large = _synthetic_plan("visibility", limit=None)
    small = replace(large, query=replace(large.query, limit=1))
    for plan in (large, small):
        sql, _ = compile_duckdb_query(plan, preserve_temporal_facts=True)
        assert "LIMIT" not in sql
    a, b = (_estimate(plan, 1000) for plan in (large, small))
    assert a.sort_working_set_bytes == b.sort_working_set_bytes
    assert a.sort_working_set_bytes == a.intermediate_bytes_upper
    assert not a.has_window
    with pytest.raises(ProviderExecutionError, match="排序/展开工作集"):
        _estimate(small, 50_000_000)


def test_deferred_string_filter_does_not_shrink_source_width():
    plan = _synthetic_plan("revision", filters=False)
    plan = replace(plan, query=replace(plan.query, filters=(
        FilterPredicate("category", FilterOperator.EQ, ("x",)),
    )))
    actual = projected_row_width_upper(plan, variable_width_upper={"category": 128})
    unfiltered = replace(plan, query=replace(plan.query, filters=()))
    assert actual == projected_row_width_upper(unfiltered, variable_width_upper={"category": 128})
    sql, params = compile_duckdb_scope_statistics(plan, variable_fields=("category",))
    with duckdb.connect(":memory:") as connection:
        connection.register(plan.object_name, pa.Table.from_pylist([
            _row(category="a" * 128), _row(revision=5, category="x"),
        ]))
        assert connection.execute(sql, params).fetchone() == (2, 128)


@pytest.mark.parametrize("temporal", [False, True])
def test_artifact_scanners_bound_prefetch_and_keep_slow_consumer_output(tmp_path, monkeypatch, temporal):
    policy = PhysicalSnapshotPolicy(row_group_size=1, small_table_max_rows=1, target_file_rows=1)
    if temporal:
        plan = replace(_forecast_plan(), snapshot_layout=policy)
        dataset = _artifact(tmp_path, plan, _forecast_rows())
        def iterator():
            return dataset.iter_batches_at(
                plan=plan, consumer_time=CUTOFF, columns=plan.query.field_ids, batch_size=1,
            )
    else:
        reference = build_dataset_artifact_ref(_snapshot(tmp_path, policy=policy), allowed_root=tmp_path)
        dataset = ArtifactResolver(tmp_path, max_batch_rows=1).resolve(reference)
        def iterator():
            return dataset.iter_batches(columns=dataset.allowed_columns, batch_size=1)
    expected = [row for batch in iterator() for row in batch.to_pylist()]
    original = ds.dataset
    original_scanner = ds.Scanner
    calls = []

    def check_options(kwargs):
        calls.append(kwargs)
        assert kwargs["use_threads"] is False
        assert kwargs["batch_readahead"] == 0
        assert kwargs["fragment_readahead"] == 1
        assert kwargs["fragment_scan_options"].pre_buffer is False

    class BoundedScanner:
        @staticmethod
        def from_fragment(*args, **kwargs):
            check_options(kwargs)
            return original_scanner.from_fragment(*args, **kwargs)

    class BoundedDataset:
        def __init__(self, actual):
            self.actual = actual

        def __getattr__(self, name):
            return getattr(self.actual, name)

        def scanner(self, **kwargs):
            check_options(kwargs)
            return self.actual.scanner(**kwargs)

    monkeypatch.setattr(ds, "dataset", lambda *args, **kwargs: BoundedDataset(original(*args, **kwargs)))
    monkeypatch.setattr(ds, "Scanner", BoundedScanner)
    actual = []
    for batch in iterator():
        time.sleep(0.001)
        actual.extend(batch.to_pylist())
    assert calls
    assert actual == expected
    assert len(dataset._files) > 1


def test_visibility_query_sort_suffix_precedes_limit(tmp_path):
    plan = _synthetic_plan("visibility", limit=1, filters=False)
    plan = replace(plan, query=replace(plan.query, sort=(*plan.query.sort, SortKey("value", True))))
    rows = [_row(value=10.0), _row(available=5, value=20.0)]
    plan = replace(plan, query=replace(plan.query, field_ids=(*plan.query.field_ids, "value")),
                   temporal_selection=replace(plan.temporal_selection,
                       public_projection=(*plan.query.field_ids, "value")))
    dataset = _artifact(tmp_path, plan, rows)
    actual = _artifact_rows(dataset, plan)
    assert [row["value"] for row in actual] == [20.0]
    assert actual == _sql_table(plan, rows).to_pylist()


def test_temporal_source_row_budget_is_not_replaced_by_query_limit(tmp_path):
    plan = _forecast_plan(max_rows=1, limit=1)
    table = pa.Table.from_pylist(_forecast_rows())
    database = tmp_path / "synthetic.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.register("source_rows", table)
        connection.execute(f'CREATE TABLE "{plan.object_name}" AS SELECT * FROM source_rows')
    from test_data_plane_provider_contract import _execution_estimate, _execution_budget

    provider = DuckDBColumnarProvider(database)
    with provider.open_temporal_source_stream(
        plan, execution_budget=_execution_budget(), execution_estimate=_execution_estimate(plan),
        scratch_root=tmp_path / "scratch",
    ) as stream:
        with pytest.raises(ProviderExecutionError, match="Arrow 批流超过预算"):
            stream.read_table()


def test_audit_as_of_filter_uses_latest_visible_forecast():
    plan = _forecast_plan(filters=(FilterPredicate(PROFIT, FilterOperator.RANGE, (1, 100)),), hidden=True)
    plan = replace(plan, query=replace(plan.query, purpose=QueryPurpose.AUDIT, as_of="2025-01-10"),
                   temporal_selection=replace(plan.temporal_selection,
                       selection_clock=SelectionClock("query_as_of")))
    assert _sql_table(plan, _forecast_rows()).num_rows == 0


def test_stable_entity_filter_restricts_source_scope_without_business_filter(tmp_path):
    plan = _forecast_plan(filters=(
        FilterPredicate(PREFIX + "code", FilterOperator.EQ, ("000001.XSHE",)),
        FilterPredicate(PROFIT, FilterOperator.RANGE, (1, 100)),
    ))
    rows = [*_forecast_rows(), *_forecast_rows(code="600000.XSHG")]
    sql, params = compile_duckdb_scope_statistics(plan, variable_fields=())
    with duckdb.connect(":memory:") as connection:
        connection.register(plan.object_name, pa.Table.from_pylist(rows))
        assert connection.execute(sql, params).fetchone() == (3,)
    dataset = _artifact(tmp_path, plan, rows)
    assert dataset.manifest["row_count"] == 3
    assert _artifact_rows(dataset, plan) == []


@pytest.mark.parametrize("entry", ["sql", "artifact"])
def test_closed_interval_revision_cannot_resurrect_previous_open_interval(tmp_path, entry):
    plan = _synthetic_plan("combined", filters=False)
    rows = [_row(revision=3), _row(revision=5, end=6)]
    actual = (_sql_table(plan, rows).to_pylist() if entry == "sql" else
              _artifact_rows(_artifact(tmp_path, plan, rows), plan))
    assert actual == []


def test_as_of_estimate_includes_hidden_scan_columns():
    consumer = _synthetic_plan("revision", filters=False)
    audit = replace(consumer, temporal_selection=replace(
        consumer.temporal_selection, selection_clock=SelectionClock("query_as_of"),
    ))
    widths = {"category": 128}
    assert projected_row_width_upper(audit, variable_width_upper=widths) == projected_row_width_upper(
        consumer, variable_width_upper=widths,
    )


def test_late_revision_is_preserved_without_becoming_visible(tmp_path):
    plan = _forecast_plan()
    plan = replace(plan, query=replace(plan.query, as_of="2025-01-10"))
    rows = _forecast_rows()
    dataset = _artifact(tmp_path, plan, rows)
    assert dataset.manifest["row_count"] == 3
    facts = [row for batch in dataset.iter_temporal_fact_batches(
        plan=plan, columns=plan.query.field_ids, batch_size=2,
    ) for row in batch.to_pylist()]
    assert [row[PROFIT] for row in facts] == [Decimal(10), Decimal(-10), Decimal(20)]
    assert [row[PROFIT] for row in _artifact_rows(dataset, plan)] == [Decimal(-10)]
    assert _artifact_rows(dataset, plan) == _sql_table(plan, rows).to_pylist()
    late_only = _artifact(tmp_path / "late-only", plan, rows[-1:])
    assert late_only.manifest["row_count"] == 1
    assert _artifact_rows(late_only, plan) == []

    beyond = "2025-01-26T16:00:00+08:00"
    assert [row[PROFIT] for row in _artifact_rows(dataset, plan, cutoff=beyond)] == [Decimal(-10)]
    assert _artifact_rows(dataset, plan, cutoff=beyond) == _sql_table(plan, rows, consumer_time=beyond).to_pylist()
