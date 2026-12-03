"""直接来源的默认路径、日期下推、PIT、恢复及零落盘预算。"""
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pytest

from research_pipeline.application import grid_data
from research_pipeline.data_plane import ArtifactResolver, DatasetArtifactRef, DatasetFilter
from research_pipeline.data_plane import service
from research_pipeline.data_plane import direct_sources as direct
from research_pipeline.data_plane.errors import SnapshotIntegrityError
from test_temporal_query_selection_regressions import _forecast_plan, _forecast_rows, _estimate, _artifact_rows, PROFIT


_REAL_CONNECT = duckdb.connect


@pytest.fixture(autouse=True)
def forbid_database(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("本测试禁止连接数据库")
    monkeypatch.setattr("duckdb.connect", forbidden)


def _table(plan):
    rows = _forecast_rows()
    columns = dict(plan.columns)
    types = {"string": pa.string(), "date32": pa.date32(), "int64": pa.int64(),
             "decimal128": pa.decimal128(38, 18), "timestamp": pa.timestamp("us")}
    fields = (plan.temporal_selection.required_scan_fields
              if plan.temporal_selection.requires_consumer_binding else plan.query.field_ids)
    schema = pa.schema([(field, types[dict(plan.field_types)[field]]) for field in fields])
    return pa.table({field: [row[columns[field]] for row in rows] for field in fields}, schema=schema)


def _source(tmp_path, monkeypatch, *, temporal=True):
    plan = _forecast_plan()
    if temporal:
        table = _table(plan)
        estimate = _estimate(plan, 3, temp_bytes=1024)
    else:
        from datetime import date
        from test_data_plane_provider_contract import _plan, _execution_estimate
        plan = _plan()
        table = pa.table({plan.event_time_field: [date(2025, 1, 2), date(2025, 1, 3)],
                          plan.instrument_field: ["000001.XSHE", "000001.XSHE"],
                          "fld_equity_daily_close": [10.0, 11.0]})
        estimate = _execution_estimate(plan)
    database = tmp_path / "source.placeholder"
    database.write_text("只读来源占位文件", encoding="utf-8")
    revision = SimpleNamespace(to_dict=lambda: {"source": "unchanged"})
    borrowed_connection = object()
    monkeypatch.setattr(direct, "open_direct_connection", lambda database: nullcontext(borrowed_connection))

    def observe_schema(name, *, connection):
        assert connection is borrowed_connection
        return SimpleNamespace(schema_revision=plan.expected_schema_revision)

    def probe(*args, connection, **kwargs):
        assert connection is borrowed_connection
        return revision

    monkeypatch.setattr(service, "DuckDBSourceInspector", lambda *a, **kw: SimpleNamespace(
        observe_current_schema=observe_schema))
    monkeypatch.setattr(service, "probe_duckdb_source", probe)
    monkeypatch.setattr(service, "require_source_unchanged", lambda a, b: None)
    monkeypatch.setattr(direct, "probe_duckdb_source", lambda *a, **kw: revision)
    events = []

    @contextmanager
    def schema_stream(database, plan, budget, estimate, **kwargs):
        assert kwargs["schema_only"] is True
        assert kwargs["connection"] is borrowed_connection
        assert budget.temp_bytes == estimate.execution_temp_bytes == 0
        events.append({"execution_budget": budget, "execution_estimate": estimate})
        yield SimpleNamespace(schema=table.schema)
    monkeypatch.setattr(direct, "open_projected_stream", schema_stream)
    result = service.reference_dataset_plan(plan=plan, data_db=database,
        artifact_root=tmp_path / "artifacts", execution_budget=direct.DataPlaneExecutionBudget(256 * 1024**2, 1024, 1),
        execution_estimate=estimate, scratch_root=tmp_path / "scratch")
    reference = DatasetArtifactRef.from_dict(result["reference"])
    dataset = ArtifactResolver(tmp_path / "artifacts").resolve(reference)
    return plan, table, estimate, reference, dataset, events


def test_descriptor_schema_no_snapshot_and_drift(tmp_path, monkeypatch):
    plan, table, _, reference, dataset, events = _source(tmp_path, monkeypatch)
    assert isinstance(reference, direct.DirectDatasetRef)
    assert direct.DirectSourceSchema(**dataset.manifest["schema"]).to_arrow_schema() == table.schema
    assert dataset.manifest["admitted_plan_hash"] == plan.plan_hash
    assert "files" not in dataset.manifest and "row_count" not in dataset.manifest
    assert not list((tmp_path / "artifacts").rglob("*.parquet"))
    assert events[0]["execution_estimate"].execution_temp_bytes == 0
    monkeypatch.setattr(direct, "probe_duckdb_source", lambda *a, **kw: SimpleNamespace(to_dict=lambda: {"source": "changed"}))
    with pytest.raises(SnapshotIntegrityError, match="修订"):
        ArtifactResolver(tmp_path / "artifacts").resolve(reference)


def test_single_point_pit_selection_runs_in_duckdb(tmp_path, monkeypatch):
    from decimal import Decimal
    from test_temporal_query_selection_regressions import CUTOFF
    from research_pipeline.data_plane.errors import QualityGateError

    plan, table, estimate, _, dataset, _ = _source(tmp_path, monkeypatch)
    calls = []

    @contextmanager
    def source(*, columns, filters, consumer_time):
        calls.append(consumer_time)
        sql, params = direct.projected_query(plan, estimate, columns=columns, filters=filters,
                                             consumer_time=consumer_time)
        # Arrow 关系驻留内存，只运行 SELECT，不创建数据库文件。
        with _REAL_CONNECT(":memory:") as connection:
            connection.register(plan.object_name, pa.table({
                physical: source_columns[field] for field, physical in plan.columns
                if field in source_columns.schema.names
            }))
            yield connection.execute(sql, params).to_arrow_reader(1)

    source_columns = table
    monkeypatch.setattr(dataset, "_source", source)
    assert _artifact_rows(dataset, plan)[0][PROFIT] == Decimal(-10)
    assert _artifact_rows(dataset, plan, columns=plan.primary_key,
                          filters=(DatasetFilter(PROFIT, "gt", 0),)) == []
    assert _artifact_rows(dataset, plan, cutoff="2025-01-30T16:00:00+08:00")[0][PROFIT] == Decimal(20)
    assert calls == [CUTOFF, CUTOFF, "2025-01-30T16:00:00+08:00"]
    with pytest.raises(SnapshotIntegrityError, match="iter_batches_at"):
        list(dataset.iter_batches(columns=plan.query.field_ids))

    precise = Decimal("9007199254740992.000001")
    profit_index = table.schema.get_field_index(PROFIT)
    source_columns = table.slice(0, 1).set_column(
        profit_index, PROFIT, pa.array([precise], type=table.schema.field(PROFIT).type),
    )
    assert _artifact_rows(dataset, plan, filters=(
        DatasetFilter(PROFIT, "gt", 9007199254740992.0),
    ))[0][PROFIT] == precise

    # 即使冲突记录在该次消费不可见，原始事实也必须在业务筛选前验收。
    source_columns = pa.concat_tables([table, table.slice(2, 1)])
    with pytest.raises(QualityGateError, match="primary_key 重复"):
        _artifact_rows(dataset, plan)
    with pytest.raises(QualityGateError, match="primary_key 重复"):
        _artifact_rows(dataset, plan, cutoff="2025-01-01T01:00:00+08:00",
                       filters=(DatasetFilter(PROFIT, "gt", 300),))


def test_parameterized_date_projection_pushdown():
    from datetime import date
    plan = _forecast_plan()
    estimate = _estimate(plan, 3)
    field = plan.event_time_field
    sql, params = direct.projected_query(plan, estimate,
        columns=(field,), filters=(DatasetFilter(field, "eq", date(2025, 1, 2)),))
    assert sql.startswith(f'SELECT "{field}" FROM (')
    assert f') AS direct_input WHERE "{field}" = ?' in sql
    assert params[-1] == date(2025, 1, 2)
    assert "2025-01-02" not in sql


def test_no_spill_rejects_required_disk():
    plan = _forecast_plan()
    estimate = _estimate(plan, 3, temp_bytes=1024)
    budget = direct.DataPlaneExecutionBudget(256 * 1024**2, 1024, 1)
    actual, adjusted = direct.no_spill_budget(budget, estimate)
    assert actual.temp_bytes == adjusted.execution_temp_bytes == 0
    assert adjusted.accepts_runtime_budget(actual)
    with pytest.raises(SnapshotIntegrityError, match="spill"):
        direct.no_spill_budget(budget, replace(estimate, required_temp_bytes=1, may_spill=True))


def test_archived_input_references_original_files_and_keeps_pit(tmp_path, monkeypatch):
    from test_archived_temporal_inputs import _case
    from research_pipeline.data_plane import archived_inputs as archive
    original, catalog, manifest = _case(tmp_path)
    budget = direct.DataPlaneExecutionBudget(1024**3, 0, 1)
    admitted, estimates, _ = archive.admit_archived_queries({"input": original.query},
        catalog=catalog, execution_budgets={"input": budget}, manifest=manifest)
    monkeypatch.setattr(archive, "publish_parquet_snapshot", lambda **kw: pytest.fail("默认归档不得复制"))
    output = tmp_path / "output"
    bundle, _ = archive.materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=output)
    reference = DatasetArtifactRef.from_dict(bundle["references"]["input"])
    dataset = ArtifactResolver(output).resolve(reference)
    assert not list(output.rglob("*.parquet"))
    assert dataset.manifest["archive_entry"]["root"] == manifest["requests"]["input"]["root"]
    assert float(_artifact_rows(dataset, admitted["input"])[0][PROFIT]) == -10.0


def test_missing_row_count_has_no_metric():
    from research_pipeline.data_plane.research_data_bundle import build_research_data_bundle
    reference = direct.DirectDatasetRef("direct/source.json", *("a" * 64 for _ in range(4)))
    plan = _forecast_plan()
    bundle = build_research_data_bundle(admitted_plan_hashes={"input": plan.plan_hash},
                                        references={"input": reference.to_dict()})
    assert grid_data._dataset_manifest_observations(data_bundle=bundle, admitted_plans={"input": plan},
        verified_dataset_manifests={"input": {"admitted_plan_hash": plan.plan_hash}}) == ([], [])

@pytest.mark.parametrize("persist", [False, True])
def test_default_direct_and_explicit_materialization(tmp_path, monkeypatch, persist):
    from contextlib import nullcontext
    from test_request_level_recovery import _plans
    plans = _plans()
    calls = []
    direct_ref = direct.DirectDatasetRef("direct/source.json", *("a" * 64 for _ in range(4)))
    parquet_ref = DatasetArtifactRef("snapshot", "a" * 64, "b" * 64, "c" * 64, "d" * 64, ("part.parquet",))

    def execute(mode, **kwargs):
        calls.append(mode)
        return {"reference": (parquet_ref if mode == "persist" else direct_ref).to_dict(),
                "database_fingerprint_after": {"size": 1, "mtime_ns": 1}}

    monkeypatch.setattr(grid_data, "reference_dataset_plan", lambda **kw: execute("direct", **kw))
    monkeypatch.setattr(grid_data, "materialize_dataset_plan", lambda **kw: execute("persist", **kw))
    monkeypatch.setattr(grid_data, "_verify_data_bundle", lambda *a: {})
    connections = []
    def fake_connect(path, *, read_only):
        assert read_only
        connections.append(path)
        return nullcontext()
    monkeypatch.setattr("duckdb.connect", fake_connect)
    grid_data._materialize_or_load_data(admitted_plans=plans,
        execution_estimates={key: object() for key in plans}, database=tmp_path / "source",
        source_databases={"source": tmp_path / "source"}, artifact_root=tmp_path / "output",
        execution_budget=direct.DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        scratch_root=tmp_path / "scratch", persist_inputs=persist)
    assert calls == ["persist" if persist else "direct"] * 3
    assert connections == [str((tmp_path / "source").resolve())]


def test_readonly_wrapped_stream_disables_spill(monkeypatch, tmp_path):
    from itertools import count
    from research_pipeline.data_plane import stream as stream_module
    plan = _forecast_plan()
    estimate = _estimate(plan, 3, temp_bytes=1024)
    budget, estimate = direct.no_spill_budget(direct.DataPlaneExecutionBudget(256 * 1024**2, 1024, 1), estimate)
    table = _table(plan)
    statements, connections = [], []

    class Connection:
        def execute(self, sql, params=None):
            statements.append((sql, params))
            return self
        def to_arrow_reader(self, batch_rows):
            return pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=1))
        def close(self):
            statements.append(("closed", None))

    def connect(path, *, read_only):
        connections.append((path, read_only))
        return Connection()

    monkeypatch.setattr("duckdb.connect", connect)
    ticks = count(0, 10)
    monkeypatch.setattr(stream_module, "perf_counter_ns", lambda: next(ticks))
    with stream_module.measure_database_reads() as first:
        stream = direct.open_projected_stream(tmp_path / "source", plan, budget, estimate,
                                             columns=tuple(table.schema.names), filters=(), schema_only=True)
        assert stream.schema == table.schema
        next(stream)
    next(stream)
    with stream_module.measure_database_reads() as second, stream:
        assert next(stream).num_rows == 1
        with pytest.raises(StopIteration):
            next(stream)
    assert (first.query_ns, first.arrow_ns) == (10, 10)
    assert (second.query_ns, second.arrow_ns) == (0, 20)
    assert connections == [(str(tmp_path / "source"), True)]
    assert ("SET temp_directory = ''", None) in statements
    assert ("SET max_temp_directory_size = '0B'", None) in statements
    assert any(sql.endswith("AS direct_schema WHERE FALSE") for sql, _ in statements)
    assert statements[-1] == ("closed", None)


def test_daily_query_has_no_budget_limit_blocking_pushdown():
    from datetime import date
    from test_data_plane_provider_contract import _plan, _execution_estimate
    plan = _plan()
    assert not plan.temporal_selection.requires_consumer_binding
    estimate = _execution_estimate(plan)
    field = plan.event_time_field
    sql, params = direct.projected_query(plan, estimate,
        columns=(field,), filters=(DatasetFilter(field, "eq", date(2025, 1, 2)),))
    assert " LIMIT ?" not in sql
    assert params[-1] == date(2025, 1, 2)
    limited = replace(plan, query=replace(plan.query, limit=1))
    limited_sql, _ = direct.projected_query(limited, estimate,
        columns=(field,), filters=(DatasetFilter(field, "eq", date(2025, 1, 2)),))
    assert " LIMIT ?" in limited_sql


@pytest.mark.parametrize("temporal", [False, True])
def test_real_synthetic_duckdb_direct_read(tmp_path, monkeypatch, temporal):
    from datetime import date
    from research_pipeline.catalog import DuckDBSourceInspector
    from test_data_plane_provider_contract import _plan, _rows, _execution_estimate
    monkeypatch.setattr(duckdb, "connect", _REAL_CONNECT)
    plan = _forecast_plan() if temporal else _plan()
    table = pa.Table.from_pylist(_forecast_rows()) if temporal else pa.table(_rows())
    database = tmp_path / "synthetic.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.register("synthetic_rows", table)
        connection.execute('CREATE TABLE "' + plan.object_name + '" AS SELECT * FROM synthetic_rows')
    inventory = DuckDBSourceInspector(database, source_profile=plan.source_profile,
        environment=plan.environment).observe_current_schema(plan.object_name)
    plan = replace(plan, expected_schema_revision=inventory.schema_revision)
    estimate = _estimate(plan, 3, temp_bytes=1024) if temporal else _execution_estimate(plan)
    budget = direct.DataPlaneExecutionBudget(256 * 1024**2, 1024, 1)
    result = service.reference_dataset_plan(plan=plan, data_db=database,
        artifact_root=tmp_path / "artifacts", execution_budget=budget,
        execution_estimate=estimate, scratch_root=tmp_path / "scratch")
    reference = DatasetArtifactRef.from_dict(result["reference"])
    dataset = ArtifactResolver(tmp_path / "artifacts").resolve(reference)
    assert reference.source_identity == dataset.manifest["source_identity"]
    assert reference.schema_hash == dataset.manifest["schema_hash"]
    assert reference.source_revision_hash == dataset.manifest["source_revision_hash"]
    assert DatasetArtifactRef.from_dict(reference.to_dict()) == reference
    assert dataset.budget.temp_bytes == dataset.estimate.execution_temp_bytes == 0
    if temporal:
        assert float(_artifact_rows(dataset, plan)[0][PROFIT]) == -10.0
        assert float(_artifact_rows(dataset, plan, cutoff="2025-01-30T16:00:00+08:00")[0][PROFIT]) == 20.0
    else:
        filters = (DatasetFilter(plan.event_time_field, "eq", date(2025, 1, 2)),)
        columns = (plan.instrument_field, "fld_equity_daily_close")
        batches = list(dataset.iter_batches(columns=columns, filters=filters, batch_size=1))
        assert sum(batch.num_rows for batch in batches) == 2
        assert all(tuple(batch.schema.names) == columns and batch.num_rows <= 1 for batch in batches)
        sql, params = direct.projected_query(plan, dataset.estimate, columns=columns, filters=filters)
        with duckdb.connect(str(database), read_only=True) as connection:
            explain = connection.execute("EXPLAIN " + sql, params).fetchall()[0][1]
        assert "2025-01-02" in explain and "Filters:" in explain
        assert not list((tmp_path / "artifacts").rglob("*.parquet"))
    assert result["database_fingerprint_before"] == result["database_fingerprint_after"]
    saved = service.materialize_dataset_plan(plan=plan, data_db=database,
        artifact_root=tmp_path / "saved", execution_budget=budget,
        execution_estimate=estimate, scratch_root=tmp_path / "save-scratch")
    saved_ref = DatasetArtifactRef.from_dict(saved["reference"])
    assert not isinstance(saved_ref, direct.DirectDatasetRef)
    assert list((tmp_path / "saved").rglob("*.parquet"))
    saved_dataset = ArtifactResolver(tmp_path / "saved").resolve(saved_ref)
    assert saved_dataset.manifest["row_count"] == 3
    if not temporal:
        with duckdb.connect(str(database)) as connection:
            connection.execute('UPDATE "' + plan.object_name + '" SET close = close + 1')
        with pytest.raises(SnapshotIntegrityError, match="修订"):
            ArtifactResolver(tmp_path / "artifacts").resolve(reference)


@pytest.mark.parametrize("persist", [False, True])
def test_archived_explicit_save_and_row_count_metric(tmp_path, persist):
    from test_archived_temporal_inputs import _case
    from research_pipeline.data_plane import archived_inputs as archive
    original, catalog, manifest = _case(tmp_path)
    budget = direct.DataPlaneExecutionBudget(1024**3, 0, 1)
    admitted, estimates, _ = archive.admit_archived_queries({"input": original.query},
        catalog=catalog, execution_budgets={"input": budget}, manifest=manifest)
    output = tmp_path / "output"
    bundle, verified = archive.materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=output, persist_inputs=persist)
    reference = DatasetArtifactRef.from_dict(bundle["references"]["input"])
    assert isinstance(reference, direct.DirectDatasetRef) is (not persist)
    assert bool(list(output.rglob("*.parquet"))) is persist
    observations, metrics = grid_data._dataset_manifest_observations(data_bundle=bundle,
        admitted_plans=admitted, verified_dataset_manifests=verified)
    assert observations[0]["row_count"] == metrics[0]["sample_size"] == 3


def test_malformed_descriptor_rejected(tmp_path, monkeypatch):
    _, _, _, reference, _, _ = _source(tmp_path, monkeypatch)
    (tmp_path / "artifacts" / reference.relative_path).write_text("{", encoding="utf-8")
    with pytest.raises(SnapshotIntegrityError, match="无法解析"):
        ArtifactResolver(tmp_path / "artifacts").resolve(reference)


@pytest.mark.parametrize("archived", [False, True])
@pytest.mark.parametrize("persist", [False, True])
def test_manifest_persist_inputs_reaches_both_sources(tmp_path, monkeypatch, archived, persist):
    database = tmp_path / "source.placeholder"
    database.write_text("来源占位文件", encoding="utf-8")
    clock = "2026-10-31T00:00:00+08:00"
    manifest = {"root_seed": 1, "fixed_clock": clock, "persist_inputs": persist}
    calls = []
    bundle = {"bundle_hash": "a" * 64}
    monkeypatch.setattr(grid_data, "load_execution_estimates", lambda *a, **kw: {})
    if archived:
        from research_pipeline.data_plane import archived_inputs as archive
        manifest["input_snapshot_manifest"] = {"fixture": True}
        def execute(**kwargs):
            calls.append(kwargs["persist_inputs"])
            return bundle, {}
        monkeypatch.setattr(archive, "materialize_archived_inputs", execute)
    else:
        def execute(**kwargs):
            calls.append(kwargs["persist_inputs"])
            return bundle
        monkeypatch.setattr(grid_data, "_materialize_or_load_data", execute)
    result = grid_data.execute_operator_graph_data(manifest=manifest, admitted_plans={},
        data_db=None if archived else database, artifact_root=tmp_path / "artifacts",
        root_seed=1, fixed_clock=clock,
        execution_budget=direct.DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        scratch_root=tmp_path / "scratch")
    assert calls == [persist]
    assert result["data_bundle"] == bundle


def test_manifest_persist_inputs_rejects_string(tmp_path):
    with pytest.raises(ValueError, match="布尔值"):
        grid_data.execute_operator_graph_data(manifest={"persist_inputs": "false"},
            admitted_plans={}, data_db=None, artifact_root=tmp_path,
            root_seed=1, fixed_clock="2026-10-31T00:00:00+08:00",
            execution_budget=direct.DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
            scratch_root=tmp_path / "scratch")


def test_archived_daily_filter_and_projection_reach_file_scanner(tmp_path, monkeypatch):
    from datetime import date
    from test_dataset_artifacts import _snapshot
    from test_data_plane_provider_contract import _plan, _execution_estimate
    from research_pipeline.data_plane.dataset_artifacts import build_dataset_artifact_ref, VerifiedDataset
    from research_pipeline.data_plane import archived_inputs as archive
    original = _plan(end=date(2025, 2, 10))
    source_root = tmp_path / "original"
    snapshot = _snapshot(source_root)
    entry = {"kind": "dataset", "original_plan": original.to_dict(),
             "root": str(source_root), "reference": build_dataset_artifact_ref(snapshot, allowed_root=source_root).to_dict(),
             "binding_id": original.binding_id}
    manifest = {"contract_version": "archived-input-manifest-v1", "requests": {"input": entry}}
    estimate = _execution_estimate(original)
    output = tmp_path / "output"
    bundle, _ = archive.materialize_archived_inputs(manifest=manifest, admitted_plans={"input": original},
        execution_estimates={"input": estimate}, execution_budget=direct.DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        artifact_root=output)
    dataset = ArtifactResolver(output).resolve(DatasetArtifactRef.from_dict(bundle["references"]["input"]))
    calls = []
    scan = VerifiedDataset._iter_ordered_file_batches
    def record(self, **kwargs):
        calls.append(kwargs)
        yield from scan(self, **kwargs)
    monkeypatch.setattr(VerifiedDataset, "_iter_ordered_file_batches", record)
    predicate = DatasetFilter(original.event_time_field, "eq", date(2025, 1, 2))
    batches = list(dataset.iter_batches(columns=("fld_equity_daily_close",), filters=(predicate,), batch_size=1))
    assert sum(batch.num_rows for batch in batches) == 1
    assert calls and calls[0]["filters"] == (predicate,)
    assert tuple(batches[0].schema.names) == ("fld_equity_daily_close",)
    assert not list(output.rglob("*.parquet"))


def test_partial_recovery_rejects_source_drift_without_rebinding(tmp_path, monkeypatch):
    from research_pipeline.data_plane import DataPlaneRequestExecutionError
    plan, _, estimate, reference, _, _ = _source(tmp_path, monkeypatch)
    partial = {"input": {
        "request_id": "input", "admitted_plan_hash": plan.plan_hash,
        "reference": reference.to_dict(), "database_fingerprint": {},
    }}
    monkeypatch.setattr(grid_data, "_load_request_partial_index", lambda path: partial)
    monkeypatch.setattr(grid_data, "_save_request_partial_index", lambda *args: pytest.fail("冻结来源失败后不得改写恢复记录"))
    monkeypatch.setattr(grid_data, "reference_dataset_plan", lambda **kwargs: pytest.fail("不得把变化后的来源绑定到原运行"))
    monkeypatch.setattr(direct, "probe_duckdb_source", lambda *args, **kwargs: SimpleNamespace(to_dict=lambda: {"source": "changed"}))
    with pytest.raises(DataPlaneRequestExecutionError) as caught:
        grid_data._materialize_or_load_data(
            admitted_plans={"input": plan}, execution_estimates={"input": estimate},
            database=tmp_path / "source.placeholder", source_databases={plan.source_profile: tmp_path / "source.placeholder"},
            artifact_root=tmp_path / "artifacts", scratch_root=tmp_path / "scratch",
            execution_budget=direct.DataPlaneExecutionBudget(256 * 1024**2, 1024, 1))
    assert caught.value.failure_payload["request_status"] == "recovery_source_invalid"
    assert "修订" in str(caught.value.__cause__)
