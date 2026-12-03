from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from dataclasses import replace
from datetime import date

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane.admission import AdmittedQueryPlan
from research_pipeline.data_plane.admitted_plan_codec import admitted_plan_from_dict
from research_pipeline.data_plane.dataset_artifacts import (
    ArtifactResolver, DatasetFilter, build_dataset_artifact_ref,
)
from research_pipeline.data_plane.errors import QueryIRInvalidError, SnapshotIntegrityError
from research_pipeline.data_plane.execution_budget import (
    DataPlaneExecutionBudget, build_provider_execution_plan,
)
from research_pipeline.data_plane.query_ir import (
    DateRangeV1, QueryBudget, QueryIR, QueryPurpose, SortKey, UniverseSelection,
)
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
from research_pipeline.data_plane.snapshot_identity import build_logical_snapshot
from research_pipeline.data_plane.snapshot_layout import PhysicalSnapshotPolicy
from research_pipeline.data_plane import snapshots
from research_pipeline.data_plane.temporal import (
    RevisionSelector, SelectionClock, TemporalSelectionPlan, VisibilityFilter,
)
from research_pipeline.platform.canonical import canonical_json, typed_canonical_hash


def layout_table(rows=15_730, *, months=61, width=0):
    per_month = (rows + months - 1) // months
    events = [date(2020 + (i // per_month) // 12, (i // per_month) % 12 + 1, 2)
              for i in range(rows)]
    values = {"event": pa.array(events, type=pa.date32()),
              "entity": pa.array(range(rows), type=pa.int64()),
              "value": pa.array([i / 100 for i in range(rows)], type=pa.float64())}
    if width:
        values["payload"] = pa.array([f"{i:08d}" + "x" * width for i in range(rows)])
    return pa.table(values)


def layout_plan(table, *, policy=None, temporal=False, optional=False):
    types = tuple((field.name, {"date32[day]": "date32", "double": "float64"}.get(
        str(field.type), str(field.type))) for field in table.schema)
    primary = ("entity", "event") if temporal else ("event", "entity")
    scan = tuple(table.schema.names)
    public = tuple(field for field in scan if field != "available")
    query = QueryIR(
        "synthetic.layout", 1, public, QueryPurpose.FEATURE,
        DateRangeV1(date(2019, 1, 1), date(2035, 12, 31)),
        UniverseSelection(snapshot_id="synthetic-scope"), (),
        tuple(SortKey(field) for field in primary),
        QueryBudget(max(1, table.num_rows * 2), max(1_000_000, table.nbytes * 2), 65_536),
        as_of="2035-12-31",
    )
    selection = TemporalSelectionPlan(
        SelectionClock("consumer_decision_time" if temporal else "query_as_of"),
        "event", scan, public, types,
        visibility_filter=VisibilityFilter("available", True) if temporal else None,
        revision_selector=RevisionSelector(primary, ("available",)) if temporal else None,
    )
    return AdmittedQueryPlan(
        query=query, catalog_hash="catalog", binding_id="synthetic", binding_version=1,
        attestation_hash="attestation", source_profile="test", environment="test",
        expected_schema_revision="schema", availability_policy_hash="available",
        revision_policy_hash="revision", object_name="synthetic",
        columns=tuple((field, field) for field in scan), field_types=types,
        field_nullables=tuple((field, True) for field in scan), primary_key=primary,
        event_time_field="event", instrument_field=None, temporal_selection=selection,
        input_claim_ceiling="research_observation", snapshot_layout=policy or PhysicalSnapshotPolicy(),
        result_cardinality="zero_or_more" if optional else "one_or_more",
    )


def layout_logical(plan, table):
    revision = SourceRevision("synthetic", "parquet", (
        SourceFileEvidence("synthetic.arrow", 10, 20),), "schema", "2035-12-31", "metadata")
    return build_logical_snapshot(plan, source_revisions=(revision,), output_schema=table.schema,
                                  provider_version="synthetic-arrow-v1", compiler_version="synthetic-v1")


def publish(root, table, plan, batch_size):
    return snapshots.publish_parquet_snapshot(
        batches=table.to_batches(max_chunksize=batch_size), schema=table.schema, plan=plan,
        logical_snapshot=layout_logical(plan, table), root=root,
        temporal_source=plan.temporal_selection.requires_consumer_binding,
    )


def read_table(path):
    manifest = snapshots.verify_parquet_snapshot(path)
    files = [str(path / item["relative_path"]) for item in manifest["files"]]
    return ds.dataset(files, format="parquet").to_table(use_threads=False)


@pytest.mark.parametrize("months", [1, 61])
@pytest.mark.parametrize("batch_size", [1, 257, 8192, 65_536])
def test_small_layout_is_independent_of_input_batches(tmp_path, months, batch_size):
    table = layout_table(months=months)
    plan = layout_plan(table)
    path = publish(tmp_path, table, plan, batch_size)
    manifest = snapshots.verify_parquet_snapshot(path)
    assert len(manifest["files"]) == 1
    assert pq.ParquetFile(path / manifest["files"][0]["relative_path"]).metadata.num_row_groups == 1
    assert read_table(path).equals(table)
    assert manifest["policy"] == plan.snapshot_layout.to_dict()
    assert publish(tmp_path, table, plan, 65_536) == path


@pytest.mark.parametrize("batch_size", [1, 9, 101])
def test_large_monthly_layout_rolls_and_filters_across_batches(tmp_path, batch_size):
    policy = PhysicalSnapshotPolicy(row_group_size=7, small_table_max_rows=7,
                                    max_buffer_bytes=200, target_file_rows=21, target_file_bytes=600)
    table = layout_table(317, months=15)
    plan = layout_plan(table, policy=policy)
    path = publish(tmp_path, table, plan, batch_size)
    manifest = snapshots.verify_parquet_snapshot(path)
    assert all(item["relative_path"].startswith("year=") for item in manifest["files"])
    for item in manifest["files"]:
        parquet = pq.ParquetFile(path / item["relative_path"])
        assert parquet.metadata.num_rows <= policy.target_file_rows
        assert all(parquet.metadata.row_group(i).num_rows <= policy.row_group_size
                   for i in range(parquet.metadata.num_row_groups))
    assert read_table(path).equals(table)
    reference = build_dataset_artifact_ref(path, allowed_root=tmp_path)
    dataset = ArtifactResolver(tmp_path).resolve(reference)
    actual = pa.Table.from_batches(list(dataset.iter_batches(
        columns=tuple(table.schema.names),
        filters=(DatasetFilter("event", "ge", date(2021, 1, 1)),
                 DatasetFilter("event", "lt", date(2021, 2, 1))),
    )))
    expected = table.filter(pa.compute.equal(table["event"], pa.scalar(date(2021, 1, 2))))
    assert actual.equals(expected)
    assert publish(tmp_path, table, plan, 317) == path


def test_streaming_writer_has_row_byte_and_open_file_bounds(tmp_path, monkeypatch):
    policy = PhysicalSnapshotPolicy(row_group_size=10, small_table_max_rows=10,
                                    max_buffer_bytes=300, target_file_rows=30, target_file_bytes=900)
    table = layout_table(301, months=3, width=40)
    plan = layout_plan(table, policy=policy)
    writers = []
    original = snapshots._SnapshotLayoutWriter

    class ObservedWriter(original):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            writers.append(self)

    monkeypatch.setattr(snapshots, "_SnapshotLayoutWriter", ObservedWriter)
    def stream():
        for index, batch in enumerate(table.to_batches(max_chunksize=11)):
            if index > 2:
                assert list(tmp_path.rglob("*.parquet"))
            yield batch
    path = snapshots.publish_parquet_snapshot(
        batches=stream(), schema=table.schema, plan=plan,
        logical_snapshot=layout_logical(plan, table), root=tmp_path,
    )
    writer = writers[0]
    assert writer.peak_buffer_rows <= policy.row_group_size
    assert writer.peak_buffer_bytes <= policy.max_buffer_bytes
    assert writer.buffer_rows == 0 and writer.writer is None
    assert read_table(path).equals(table)
    for entry in snapshots.verify_parquet_snapshot(path)["files"]:
        assert pq.ParquetFile(path / entry["relative_path"]).read().nbytes <= policy.target_file_bytes


@pytest.mark.parametrize("optional", [False, True])
def test_empty_layout_contract(tmp_path, optional):
    table = layout_table().slice(0, 0)
    plan = layout_plan(table, optional=optional)
    if not optional:
        with pytest.raises(SnapshotIntegrityError, match="不允许发布空"):
            publish(tmp_path, table, plan, 1)
    else:
        path = publish(tmp_path, table, plan, 1)
        assert read_table(path).equals(table)
        assert len(snapshots.verify_parquet_snapshot(path)["files"]) == 1


def test_oversized_single_row_is_rejected_and_staging_removed(tmp_path):
    table = layout_table(1, width=300)
    policy = PhysicalSnapshotPolicy(max_buffer_bytes=100)
    with pytest.raises(SnapshotIntegrityError, match="单行"):
        publish(tmp_path, table, layout_plan(table, policy=policy), 1)
    assert not list(tmp_path.glob(".staging-*"))


@pytest.mark.parametrize("small", [True, False])
def test_temporal_versions_keep_source_order_and_visibility(tmp_path, small):
    table = pa.table({
        "event": pa.array([date(2020, 12, 2), date(2020, 12, 2), date(2021, 1, 2),
                           date(2020, 11, 2), date(2020, 11, 2)], type=pa.date32()),
        "entity": [1, 1, 1, 2, 2], "value": [1., 2., 3., 4., 5.],
        "available": pa.array([date(2020, 12, 3), date(2020, 12, 5), date(2021, 1, 3),
                               date(2020, 11, 3), date(2020, 11, 5)], type=pa.date32()),
    })
    policy = PhysicalSnapshotPolicy() if small else PhysicalSnapshotPolicy(
        row_group_size=2, small_table_max_rows=2, target_file_rows=2)
    plan = layout_plan(table, policy=policy, temporal=True)
    path = publish(tmp_path, table, plan, 1)
    assert read_table(path).equals(table)
    assert publish(tmp_path, table, plan, 5) == path
    reference = build_dataset_artifact_ref(path, allowed_root=tmp_path)
    dataset = ArtifactResolver(tmp_path).resolve(reference)
    result = pa.Table.from_batches(list(dataset.iter_batches_at(
        plan=plan, consumer_time=date(2020, 12, 4), columns=plan.query.field_ids, batch_size=2)))
    assert result["value"].to_pylist() == [1., 5.]
    assert dataset.manifest["row_count"] == 5
    assert all(item.startswith("primary-key-stream/") for item in reference.partitions)


def test_plan_freezes_full_policy_and_rejects_resume_identity_drift(tmp_path):
    table = layout_table(10)
    plan = layout_plan(table)
    assert admitted_plan_from_dict(plan.to_dict()) == plan
    changed = replace(plan, snapshot_layout=replace(plan.snapshot_layout, max_buffer_bytes=1024))
    assert plan.plan_hash != changed.plan_hash
    assert layout_logical(plan, table).logical_snapshot_id != layout_logical(changed, table).logical_snapshot_id
    tampered = plan.to_dict()
    tampered["snapshot_layout"]["max_buffer_bytes"] = 1024
    with pytest.raises(QueryIRInvalidError, match="QueryPlan hash 校验失败"):
        admitted_plan_from_dict(tampered)
    with pytest.raises(SnapshotIntegrityError, match="冻结策略"):
        snapshots.publish_parquet_snapshot(
            batches=table.to_batches(), schema=table.schema, plan=plan,
            logical_snapshot=layout_logical(plan, table), root=tmp_path, policy=changed.snapshot_layout)
    old = replace(plan, snapshot_layout=None)
    assert "snapshot_layout" not in old.to_dict()
    assert admitted_plan_from_dict(old.to_dict()) == old
    with pytest.raises(SnapshotIntegrityError, match="旧计划"):
        publish(tmp_path, table, old, 1)


def test_legacy_manifest_remains_read_only_with_distinct_identity(tmp_path):
    table = layout_table(10)
    path = publish(tmp_path, table, layout_plan(table), 1)
    current = snapshots.verify_parquet_snapshot(path)
    legacy = dict(current)
    legacy["policy"] = {"policy_id": "daily-year-month-v1", "compression": "zstd",
                        "row_group_size": 65536, "partitioning": "event-year-month",
                        "writer_version": "pyarrow-parquet-v1"}
    legacy["physical_snapshot_id"] = typed_canonical_hash(
        {key: value for key, value in legacy.items() if key != "physical_snapshot_id"})
    (path / "manifest.json").write_text(canonical_json(legacy), encoding="utf-8")
    (path / "COMMITTED").write_text(legacy["physical_snapshot_id"], encoding="utf-8")
    before = (path / "manifest.json").read_bytes()
    assert snapshots.verify_parquet_snapshot(path) == legacy
    assert legacy["physical_snapshot_id"] != current["physical_snapshot_id"]
    assert (path / "manifest.json").read_bytes() == before


def test_layout_buffer_is_reserved_independently_of_read_batch():
    table = layout_table(10)
    plan = layout_plan(table)
    budget = DataPlaneExecutionBudget(256 * 1024**2, 0, 1)
    allocation = build_provider_execution_plan(plan, budget)
    assert allocation.batch_writer_memory_bytes == (
        allocation.max_batch_bytes + 3 * plan.snapshot_layout.max_buffer_bytes)
    assert allocation.batch_writer_memory_bytes + allocation.duckdb_memory_bytes + allocation.process_reserve_bytes == budget.memory_bytes


@pytest.mark.parametrize("change", [{"row_group_size": 0}, {"max_buffer_bytes": 0},
                                     {"policy_id": "daily-year-month-v1"},
                                     {"target_file_rows": 1}, {"target_file_bytes": 1}])
def test_invalid_layout_policy_is_rejected(change):
    with pytest.raises(SnapshotIntegrityError):
        PhysicalSnapshotPolicy(**change)


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("batch_size", [1, 3])
def test_code_first_catalog_query_preserves_month_scan_order(tmp_path, large, batch_size):
    from research_pipeline.catalog import CompiledCatalog, DriftAttestation, PolicyContract
    from research_pipeline.data_plane.admission import admit_query
    from research_pipeline.data_plane.providers.sql import compile_duckdb_query

    catalog = load_synthetic_compiled_catalog()
    dataset = catalog.datasets["cn_finance.profit_forecast_event"]
    binding = next(item for item in catalog.bindings.values()
                   if item["dataset_id"] == dataset["dataset_id"])
    drift = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash, binding["binding_id"], binding["source_profile"],
        binding["environment"], binding["expected_schema_revision"],
        binding["expected_schema_revision"], drift.content_hash, True)
    fields = tuple(dataset["primary_key"])
    query = QueryIR(
        dataset["dataset_id"], dataset["dataset_version"], fields, QueryPurpose.AUDIT,
        DateRangeV1(date(2024, 12, 1), date(2025, 1, 31)),
        UniverseSelection(("000001.XSHE", "600000.XSHG")), (),
        tuple(SortKey(field) for field in fields), QueryBudget(10, 1000000, batch_size),
        as_of="2025-02-01")
    plan = admit_query(query, catalog=catalog, binding=binding, attestation=attestation)
    if large:
        plan = replace(plan, snapshot_layout=PhysicalSnapshotPolicy(
            row_group_size=1, small_table_max_rows=1, target_file_rows=2))
    code, event, period, type_id = fields
    table = pa.table({
        code: ["000001.XSHE", "000001.XSHE", "600000.XSHG", "600000.XSHG"],
        event: pa.array([date(2024, 12, 2), date(2025, 1, 2)] * 2, type=pa.date32()),
        period: pa.array([date(2024, 9, 30)] * 4, type=pa.date32()),
        type_id: pa.array([1] * 4, type=pa.int64()),
    }).select(plan.query.field_ids)
    path = publish(tmp_path, table, plan, batch_size)
    # 这是原月份目录逐片扫描顺序，不在比较前重排实际输出。
    expected = table.take(pa.array([0, 2, 1, 3]))
    assert read_table(path).equals(expected)
    assert not expected.equals(table)
    sql, _ = compile_duckdb_query(plan, materialized_snapshot=True)
    ordering = ", ".join(f'"{field}" ASC' for field in fields)
    assert f"ORDER BY {ordering}" in sql



def test_tiny_input_batches_bound_fragment_metadata(tmp_path, monkeypatch):
    table = layout_table(15_730, width=40)
    plan = layout_plan(table)
    observed = []
    original = snapshots._SnapshotLayoutWriter
    class ObservedWriter(original):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            observed.append(self)
    monkeypatch.setattr(snapshots, "_SnapshotLayoutWriter", ObservedWriter)
    path = publish(tmp_path, table, plan, 1)
    writer = observed[0]
    assert writer.peak_buffer_batches == 64
    assert writer.peak_buffer_bytes <= plan.snapshot_layout.max_buffer_bytes
    assert read_table(path).equals(table)



def code_first_layout_table_plan(*, securities=2000, months=48, batch_size=8192):
    from research_pipeline.catalog import CompiledCatalog, DriftAttestation, PolicyContract
    from research_pipeline.data_plane.admission import admit_query

    catalog = load_synthetic_compiled_catalog()
    dataset = catalog.datasets["cn_finance.profit_forecast_event"]
    binding = next(item for item in catalog.bindings.values()
                   if item["dataset_id"] == dataset["dataset_id"])
    drift = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash, binding["binding_id"], binding["source_profile"],
        binding["environment"], binding["expected_schema_revision"],
        binding["expected_schema_revision"], drift.content_hash, True)
    fields = tuple(dataset["primary_key"])
    codes = tuple(f"{index:06d}.XSHE" for index in range(1, securities + 1))
    dates = [date(2020 + month // 12, month % 12 + 1, 2) for month in range(months)]
    rows = securities * months
    query = QueryIR(
        dataset["dataset_id"], dataset["dataset_version"], fields, QueryPurpose.AUDIT,
        DateRangeV1(dates[0], dates[-1]), UniverseSelection(codes), (),
        tuple(SortKey(field) for field in fields), QueryBudget(rows, rows * 100, batch_size),
        as_of="2035-02-01")
    plan = admit_query(query, catalog=catalog, binding=binding, attestation=attestation)
    code, event, period, type_id = fields
    table = pa.table({
        code: [value for value in codes for _ in dates],
        event: pa.array(dates * securities, type=pa.date32()),
        period: pa.array([date(2019, 12, 31)] * rows, type=pa.date32()),
        type_id: pa.array([1] * rows, type=pa.int64()),
    }).select(plan.query.field_ids)
    expected = table.take(pa.array([
        security * months + month for month in range(months) for security in range(securities)
    ]))
    return table, plan, expected


@pytest.mark.parametrize("batch_size", [8192, 65536])
def test_default_large_code_first_layout_bounds_month_files(tmp_path, batch_size):
    table, plan, expected = code_first_layout_table_plan(batch_size=batch_size)
    assert table.num_rows > plan.snapshot_layout.small_table_max_rows
    path = publish(tmp_path, table, plan, batch_size)
    manifest = snapshots.verify_parquet_snapshot(path)
    assert len(manifest["files"]) == 48
    assert read_table(path).equals(expected)
    reference = build_dataset_artifact_ref(path, allowed_root=tmp_path)
    dataset = ArtifactResolver(tmp_path).resolve(reference)
    event = plan.event_time_field
    actual_month = pa.Table.from_batches(list(dataset.iter_batches(
        columns=plan.query.field_ids,
        filters=(DatasetFilter(event, "ge", date(2021, 1, 1)),
                 DatasetFilter(event, "lt", date(2021, 2, 1))),
    )))
    expected_month = expected.filter(pa.compute.equal(expected[event], pa.scalar(date(2021, 1, 2))))
    assert actual_month.equals(expected_month)
    assert publish(tmp_path, table, plan, 96000) == path


def test_code_first_month_merge_rolls_at_file_limit_and_cleans_spool(tmp_path, monkeypatch):
    monkeypatch.setattr(snapshots.tempfile, "tempdir", str(tmp_path))
    table, plan, expected = code_first_layout_table_plan(securities=200, months=24)
    policy = PhysicalSnapshotPolicy(row_group_size=64, small_table_max_rows=64,
                                    target_file_rows=128)
    plan = replace(plan, snapshot_layout=policy)
    path = publish(tmp_path / "output", table, plan, 37)
    manifest = snapshots.verify_parquet_snapshot(path)
    assert len(manifest["files"]) == 48
    assert read_table(path).equals(expected)
    assert all(pq.ParquetFile(path / entry["relative_path"]).metadata.num_rows <= 128
               for entry in manifest["files"])
    assert not list(tmp_path.glob("rp-snapshot-months-*"))
    assert publish(tmp_path / "output", table, plan, 311) == path
