"""公告日期按下一实际交易日交付，覆盖准入及真实因果读取。"""

from dataclasses import replace
from contextlib import contextmanager, nullcontext
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane.temporal import VisibilityFilter
from research_pipeline.catalog import (CompiledCatalog, DatasetContract, DriftAttestation,
    FieldContract, PhysicalBindingContract, PolicyContract)
from research_pipeline.catalog.compiler import COMPILER_VERSION, LOCK_FORMAT_VERSION
from research_pipeline.data_plane import admit_query
from research_pipeline.data_plane.query_ir import QueryPurpose, SortKey, UniverseSelection
from research_pipeline.data_plane.providers.sql import compile_duckdb_query
from research_pipeline.data_plane.dataset_files import VerifiedDataset
from research_pipeline.data_plane.direct_sources import DirectVerifiedDataset, projected_query
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.project_causal_admission import validate_project_causal_admitted_sources
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.causal_time import CausalTimeContractError
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal import CausalReadTrace, daily_source_times

from test_project_causal_daily import _daily, _daily_admitted
from test_project_causal_admission import _recipe


RULE = "next_session_open_following_publication_date"


@pytest.fixture(autouse=True)
def forbid_database(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("公告日期测试禁止连接数据库")
    monkeypatch.setattr("duckdb.connect", forbidden)


def binding():
    return {"rule": RULE, "timezone": "Asia/Shanghai", "calendar_id": "publication-calendar",
            "calendar_source": "确定性交易日历",
            "sessions": ["2024-01-04", "2024-01-05", "2024-01-08", "2024-01-09"]}


@pytest.mark.parametrize("published,expected", [
    ("2024-01-04", "2024-01-05"), ("2024-01-05", "2024-01-08"),
    ("2024-01-06", "2024-01-08"), ("2024-01-07", "2024-01-08"),
])
def test_publication_waits_for_strictly_later_session(published, expected):
    observations, available = daily_source_times(pd.Series([published], index=[7]), binding())
    assert observations.iloc[0] == pd.Timestamp(published + "T00:00:00+08:00")
    assert available.iloc[0] == pd.Timestamp(expected + "T09:30:00+08:00")
    assert available.index.tolist() == [7]


def test_long_holiday_and_missing_calendar_tail():
    calendar = {**binding(), "sessions": ["2024-02-08", "2024-02-19", "2024-02-20"]}
    _, available = daily_source_times(pd.Series(["2024-02-10"]), calendar)
    assert available.iloc[0] == pd.Timestamp("2024-02-19T09:30:00+08:00")
    for day in ("2024-02-07", "2024-02-20"):
        with pytest.raises(CausalTimeContractError, match="冻结日历|后续交易日"):
            daily_source_times(pd.Series([day]), calendar)


@pytest.mark.parametrize("decision,expected", [
    ("2024-01-08T09:29:59+08:00", []),
    ("2024-01-08T09:30:00+08:00", [6., 7.]),
])
def test_actual_causal_delivery_excludes_same_day_and_future_publications(decision, expected):
    payload = _daily(decision=decision)
    payload["sources"][0]["daily_time"] = binding()
    plan = parse_causal_plan(payload)
    table = pa.table({"date": [date(2024, 1, day) for day in (6, 7, 8)], "value": [6., 7., 8.]})
    def batches(*, columns, partition_ids, batch_size):
        yield "2024-01", table.select(columns).to_batches()[0]
    trace = CausalReadTrace(plan, plan.work_items[0])
    values = [value for batch in trace.wrap_input("bars", batches).iter_batches()
              for value in batch["value"].to_pylist()]
    assert values == expected
    assert parse_causal_plan(plan.to_dict()) == plan
    if expected:
        assert trace.core_time_facts().to_pandas().max_source_available_time.max() == pd.Timestamp(decision)


def admitted_publications():
    base = _daily_admitted()
    policy = {"status": "approved", "policy_type": "availability", "rules": {
        "available_after": RULE, "available_time_field": "date", "timezone": "Asia/Shanghai",
        "publication_time_granularity": "date", "same_publication_day_use": "reject",
    }}
    admitted = replace(base, daily_availability_policy_ref=None, daily_availability_rule=None,
        availability_policy_hash=typed_canonical_hash(policy),
        temporal_selection=replace(base.temporal_selection, visibility_filter=VisibilityFilter("date", False)))
    dataset = {"dataset_version": base.query.dataset_version, "event_time_field": "date",
               "available_time_policy": "publication", "frequency": "event", "primary_key": ["id"]}
    catalog = SimpleNamespace(catalog_hash=base.catalog_hash, datasets={base.query.dataset_id: dataset},
                              policies={"publication": policy})
    payload = _daily()
    payload["sources"][0]["daily_time"] = {**binding(), "sessions": binding()["sessions"] + ["2024-01-10"]}
    return payload, admitted, catalog


def publication_catalog():
    policies = [PolicyContract("publication", 1, "availability", {
        "available_after": RULE, "available_time_field": "date", "timezone": "Asia/Shanghai",
        "publication_time_granularity": "date", "same_publication_day_use": "reject"}),
        PolicyContract("revision.none.v1", 1, "revision", {"mode": "none"}),
        PolicyContract("drift", 1, "schema_drift", {"schema_changed": "reject"})]
    fields = [FieldContract(name, "publication." + name, 1, dtype, semantic, unit, False,
        "publication", ("event",), ("stock",), adjustment_allowed=("none",),
        observation_model="market_event", observation_keys={"event_time_field": "date", "available_time_field": "date"})
        for name, dtype, semantic, unit in (("date", "date32", "date", "day"),
                                           ("value", "float64", "ratio", "dimensionless"))]
    dataset = DatasetContract("publications", 1, "cn_stock", "stock", "event", ("value",),
        ("date", "value"), "date", "publication", "drift", ("value", "date"), entity_axis="relation")
    binding = PhysicalBindingContract("publications.local", 1, "publications", 1, "source", "prod",
        "publications", "a" * 64, "drift", {name: {"kind": "direct", "column": name} for name in ("date", "value")})
    payload = {"lock_format_version": LOCK_FORMAT_VERSION, "compiler_version": COMPILER_VERSION,
        "compile_id": typed_canonical_hash({"fixture": "publication"})[:24], "fields": [field.to_dict() for field in fields],
        "datasets": [dataset.to_dict()], "policies": [policy.to_dict() for policy in policies],
        "bindings": [binding.to_dict()], "transforms": []}
    payload["catalog_hash"] = typed_canonical_hash(payload)
    return CompiledCatalog.from_payload(payload)


def compiled_publications(purpose=QueryPurpose.FEATURE):
    _, base, _ = admitted_publications()
    query = replace(base.query, dataset_id="publications", dataset_version=1,
                    purpose=purpose, sort=(SortKey("value"), SortKey("date")),
                    universe=UniverseSelection(snapshot_id="publication-events"))
    catalog = publication_catalog()
    binding = catalog.bindings["publications.local"]
    attestation = DriftAttestation(catalog.catalog_hash, binding["binding_id"], "source", "prod",
        binding["expected_schema_revision"], binding["expected_schema_revision"],
        PolicyContract(**dict(catalog.policies["drift"])).content_hash, True)
    return admit_query(query, catalog=catalog, binding=binding, attestation=attestation)


def test_publication_source_compiles_to_consumer_clock_without_self_comparison():
    plan = compiled_publications()
    assert plan.temporal_selection.selection_clock.source == "consumer_decision_time"
    assert not plan.temporal_selection.visibility_filter.inclusive
    sql, _ = compile_duckdb_query(plan, preserve_temporal_facts=True)
    assert '"date" < "date"' not in sql
    assert '"__visible"' not in sql
    projected, _ = projected_query(plan, SimpleNamespace(json_array_projection=None), columns=("date", "value"), filters=())
    assert '"date" < "date"' not in projected
    bound, parameters = compile_duckdb_query(plan.bind_consumer_time("2024-01-08T09:30:00+08:00"))
    assert '"date" < ?' in bound
    assert date(2024, 1, 8) in parameters
    assert compiled_publications(QueryPurpose.AUDIT).temporal_selection.selection_clock.source == "query_as_of"


@pytest.mark.parametrize("storage", ["direct", "parquet"])
@pytest.mark.parametrize("decision,expected", [
    ("2024-01-08T09:29:59+08:00", []),
    ("2024-01-08T09:30:00+08:00", [6., 7.]),
])
def test_compiled_publication_reaches_real_temporal_and_causal_consumers(tmp_path, storage, decision, expected):
    plan = compiled_publications()
    table = pa.table({"date": [date(2024, 1, day) for day in (6, 7, 8)], "value": [6., 7., 8.]})
    manifest = {"temporal_source": True, "admitted_plan_hash": plan.plan_hash, "source_kind": "duckdb"}
    if storage == "parquet":
        path = tmp_path / "publications.parquet"
        pq.write_table(table, path)
        manifest.update(files=[{"relative_path": path.name}], physical_snapshot_id="fixture-publications",
                        schema_hash=typed_canonical_hash(str(table.schema)), source_revision_hash="0" * 64)
        reference = SimpleNamespace(partitions=(path.name,), manifest_hash=typed_canonical_hash(manifest),
            physical_snapshot_id=manifest["physical_snapshot_id"], schema_hash=manifest["schema_hash"],
            source_revision_hash=manifest["source_revision_hash"])
        dataset = VerifiedDataset(files=(path,), file_resolver=lambda: (path,), schema=table.schema,
            allowed_columns=tuple(table.column_names), max_batch_rows=8192, max_batch_bytes=10000,
            manifest=manifest, reference=reference)
    else:
        dataset = object.__new__(DirectVerifiedDataset)
        dataset.plan, dataset.schema, dataset.manifest = plan, table.schema, manifest
        dataset.max_batch_rows, dataset.max_batch_bytes = 8192, 10000
        from test_data_plane_provider_contract import _execution_estimate
        from test_direct_sources import _REAL_CONNECT

        dataset.estimate = _execution_estimate(plan)

        @contextmanager
        def source(*, columns, filters, consumer_time):
            sql, params = projected_query(plan, dataset.estimate, columns=columns,
                                          filters=filters, consumer_time=consumer_time)
            with _REAL_CONNECT(":memory:") as connection:
                connection.register(plan.object_name, table)
                yield connection.execute(sql, params).to_arrow_reader(1)
        dataset._source = source
    payload = _daily(decision=decision)
    payload["sources"][0]["daily_time"] = binding()
    causal = parse_causal_plan(payload)
    def batches(*, columns, partition_ids, batch_size):
        for batch in dataset.iter_batches_at(plan=plan, consumer_time=decision,
                                            columns=tuple(columns), batch_size=batch_size):
            yield "2024-01", batch
    trace = CausalReadTrace(causal, causal.work_items[0])
    values = [value for batch in trace.wrap_input("bars", batches).iter_batches() for value in batch["value"].to_pylist()]
    assert values == expected


def test_event_publication_admission_and_calendar_tail():
    payload, admitted, catalog = admitted_publications()
    validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=catalog)
    payload["sources"][0]["daily_time"]["sessions"].pop()
    with pytest.raises(ResearchPackageError, match="覆盖请求"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=catalog)


@pytest.mark.parametrize("storage", ["direct", "parquet"])
@pytest.mark.parametrize("decision,expected", [
    ("2024-01-08T09:29:59+08:00", [4.]),
    ("2024-01-08T09:30:00+08:00", [4., 6., 6.5, 7.]),
])
def test_admitted_publication_supervisor_and_worker(tmp_path, monkeypatch, storage, decision, expected):
    from research_pipeline.data_plane import (DatasetArtifactRef, DataPlaneExecutionBudget,
        build_dataset_artifact_ref, build_logical_snapshot, publish_parquet_snapshot)
    from research_pipeline.data_plane import direct_sources as direct, service
    from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
    from research_pipeline.extensions import ProjectOperatorContext
    from research_pipeline.runtime.adapters import common
    from research_pipeline.runtime.project_causal_execution import _causal_inputs
    from research_pipeline.runtime.project_causal_worker import CausalArchiveReaders, run_causal_entry
    from research_pipeline.runtime.project_table_input import ProjectTableInput
    from test_data_plane_provider_contract import _execution_estimate

    admitted = compiled_publications()
    payload = _daily(decision=decision)
    payload["sources"][0]["daily_time"] = {**binding(), "sessions": binding()["sessions"] + ["2024-01-10"]}
    validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=publication_catalog())
    payload["work_items"][0]["window_start"] = "2024-01-04T00:00:00+08:00"
    causal = parse_causal_plan(payload)
    table = pa.table({"date": [date(2024, 1, day) for day in (4, 6, 6, 7, 8, 9)],
                      "value": [4., 6., 6.5, 7., 8., 9.]})
    revision = SourceRevision("fixture", "duckdb", (SourceFileEvidence("source.placeholder", 10, 20),),
                              "schema", "2024-01-10", "metadata")
    root = tmp_path / "data"
    if storage == "parquet":
        logical = build_logical_snapshot(admitted, source_revisions=(revision,), output_schema=table.schema,
            provider_version="fixture-provider", compiler_version="fixture-compiler")
        snapshot = publish_parquet_snapshot(batches=table.to_batches(max_chunksize=1), schema=table.schema,
            plan=admitted, logical_snapshot=logical, root=root, temporal_source=True)
        reference = build_dataset_artifact_ref(snapshot, allowed_root=root)
    else:
        database = tmp_path / "source.placeholder"
        database.write_text("内存事件流来源", encoding="utf-8")
        monkeypatch.setattr(direct, "open_direct_connection", lambda database: nullcontext(object()))
        monkeypatch.setattr(service, "DuckDBSourceInspector", lambda *a, **kw: SimpleNamespace(
            observe_current_schema=lambda name, **kwargs: SimpleNamespace(schema_revision=admitted.expected_schema_revision)))
        monkeypatch.setattr(service, "probe_duckdb_source", lambda *a, **kw: revision)
        monkeypatch.setattr(direct, "probe_duckdb_source", lambda *a, **kw: revision)

        @contextmanager
        def stream(database, plan, budget, estimate, *, columns, filters, schema_only=False, **kwargs):
            sql, _ = projected_query(plan, estimate, columns=columns, filters=filters)
            assert '"date" < "date"' not in sql
            selected = table.select(columns)
            if schema_only:
                yield SimpleNamespace(schema=selected.schema)
            else:
                from research_pipeline.data_plane.dataset_files import _filter_expression
                import pyarrow.dataset as ds
                expression = _filter_expression(filters, allowed_columns=columns, schema=selected.schema)
                yield ds.dataset(selected).scanner(filter=expression, batch_size=1).to_reader()
        monkeypatch.setattr(direct, "open_projected_stream", stream)
        result = service.reference_dataset_plan(plan=admitted, data_db=database, artifact_root=root,
            execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
            execution_estimate=_execution_estimate(admitted), scratch_root=tmp_path / "scratch")
        reference = DatasetArtifactRef.from_dict(result["reference"])
    monkeypatch.setattr(common, "_input_data_bundle", lambda *a: {
        "references": {"prices": reference.to_dict()}, "admitted_plan_hashes": {"prices": admitted.plan_hash}})
    monkeypatch.setattr(common, "_input_external_root", lambda *a: tmp_path)
    node = SimpleNamespace(inputs={"bars": SimpleNamespace(artifact_ref=SimpleNamespace(artifact_type="data.query.v1"))})
    prepared = _causal_inputs(node, SimpleNamespace(admitted_plans={"prices": admitted}), causal)
    inputs, identities, timezones = prepared
    view = inputs[0]
    original = ProjectTableInput(port="bars", artifact_type=view.artifact.artifact_type,
        source_identity=view.artifact.artifact_key, source_root=view.source_root,
        files=tuple({"relative_path": name, "byte_size": (view.source_root / name).stat().st_size} for name in view.files))
    context = ProjectOperatorContext("fixture", "run", "node", "attempt", "2024-02-01T00:00:00+08:00", 0, {})
    def entry(context, inputs, output_root):
        return [value for batch in inputs[0].iter_batches(columns=("value",), batch_size=1)
                for value in batch["value"].to_pylist()]
    readers = CausalArchiveReaders()
    try:
        actual, evidence = run_causal_entry(entry, context, (original,), None, {
            "plan": payload, "inherited_lineage": [], "partition_identities": identities,
            "source_timezones": timezones, "direct_sources": prepared.direct_sources}, archive_readers=readers)
    finally:
        readers.close()
    assert actual == expected
    expected_dates = ["2024-01-04"] + (["2024-01-06", "2024-01-07"] if len(expected) > 1 else [])
    assert evidence["lineage"][0]["delivered_dates"] == expected_dates
    assert pd.Timestamp(evidence["lineage"][0]["available_time"]) <= pd.Timestamp(decision)


def test_publication_raw_events_reject_query_limit():
    payload, _, _ = admitted_publications()
    admitted = compiled_publications()
    admitted = replace(admitted, query=replace(admitted.query, limit=1))
    with pytest.raises(ResearchPackageError, match="完整事件"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=publication_catalog())


def test_publication_raw_events_preserve_query_as_of_boundary():
    payload, _, _ = admitted_publications()
    admitted = compiled_publications()
    admitted = replace(admitted, query=replace(admitted.query, as_of="2024-01-09"))
    payload["work_items"][0]["decision_time"] = "2024-01-10T09:30:00+08:00"
    with pytest.raises(ResearchPackageError, match="决策日期不能晚于 QueryIR as_of"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=publication_catalog())


@pytest.mark.parametrize("kind", ["label", "revision", "interval"])
def test_publication_raw_event_access_does_not_authorize_other_selection(kind):
    from research_pipeline.data_plane.temporal import RevisionSelector, EffectiveIntervalSelector
    payload, _, _ = admitted_publications()
    admitted = compiled_publications(QueryPurpose.LABEL if kind == "label" else QueryPurpose.FEATURE)
    if kind == "label":
        payload = _daily("label")
        payload["sources"][0]["daily_time"] = {**binding(), "sessions": binding()["sessions"] + ["2024-01-10"]}
    else:
        selector = ({"revision_selector": RevisionSelector(("value",), ("date",))} if kind == "revision" else
                    {"effective_interval_selector": EffectiveIntervalSelector(("value",), "date", "date", True, False)})
        admitted = replace(admitted, temporal_selection=replace(admitted.temporal_selection, **selector))
    with pytest.raises(ResearchPackageError, match="逐决策快照"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=publication_catalog())


@pytest.mark.parametrize("change", ["inclusive", "missing_visibility", "wrong_field", "same_day", "granularity", "listing"])
def test_publication_admission_rejects_inconsistent_source_facts(change):
    payload, admitted, catalog = admitted_publications()
    if change in {"inclusive", "missing_visibility", "wrong_field"}:
        visibility = {"inclusive": VisibilityFilter("date", True), "missing_visibility": None,
                      "wrong_field": VisibilityFilter("value", False)}[change]
        admitted = replace(admitted, temporal_selection=replace(admitted.temporal_selection, visibility_filter=visibility))
    elif change == "listing":
        catalog.datasets[admitted.query.dataset_id]["frequency"] = "reference"
    else:
        rules = catalog.policies["publication"]["rules"]
        rules["same_publication_day_use" if change == "same_day" else "publication_time_granularity"] = "allow" if change == "same_day" else "timestamp"
        admitted = replace(admitted, availability_policy_hash=typed_canonical_hash(catalog.policies["publication"]))
    with pytest.raises(ResearchPackageError, match="公告日期"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=catalog)
