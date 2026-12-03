"""真实 raw 分钟分区进入因果读取时复用既有质量流。"""

from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane import ProviderExecutionError, inspect_parquet_partition
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.runtime.contracts import ArtifactRef
from research_pipeline.runtime.errors import RuntimeIntegrityError
from research_pipeline.data_plane.errors import SnapshotIntegrityError
from research_pipeline.runtime.project_causal_minute import (
    build_causal_minute_descriptor, load_causal_minute_input,
)
from research_pipeline.runtime.project_operator_runtime import ProjectRuntimeInput
from research_pipeline.runtime.project_operator_worker import _load_input
from test_project_operator_partitioned_input import _dataset


def _input(root: Path, dataset):
    return ProjectRuntimeInput.from_verified(
        ArtifactRef("bars", "data.minute-bars.v1", dataset.reference_id, dataset.reference_id),
        canonical_json({
            "partitioned_dataset": dataset.to_dict(),
            "allowed_roots": {"minute_data": str(root)},
            "column_map": {"logical_event": "dt", "logical_volume": "volume"},
        }).encode(),
        typed_canonical_hash([partition.schema_hash for partition in dataset.partitions]),
    )


def _group(root, dataset, selected=("2023-01", "2023-02")):
    payload = build_causal_minute_descriptor(
        _input(root, dataset), invocation={"run_id": "run", "attempt_id": "attempt"},
        partition_ids=selected,
    )
    group = load_causal_minute_input(payload, load_partition=lambda part: _load_input(
        part, attempt_root=root, run_id="run", attempt_id="attempt",
    ))
    return group, payload


def test_minute_causal_group_reads_real_two_months_with_logical_columns(tmp_path):
    group, payload = _group(tmp_path, _dataset(tmp_path))
    batches = list(group.iter_partition_batches(
        columns=("logical_event", "logical_volume"),
        partition_ids=("2023-01", "2023-02"), batch_size=67,
    ))
    group.assert_complete()
    assert {month for month, _ in batches} == {"2023-01", "2023-02"}
    assert sum(batch.num_rows for _, batch in batches) == 480
    assert all(batch.schema.names == ["logical_event", "logical_volume"] for _, batch in batches)
    assert all(part["input_kind"] == "partition" for part in payload["partitions"])
    assert {key for key in group._partitions} == {"2023-01", "2023-02"}


def test_minute_causal_group_rejects_partial_stream_consumption(tmp_path):
    group, _ = _group(tmp_path, _dataset(tmp_path))
    reader = group.iter_partition_batches(
        columns=("logical_event", "logical_volume"), partition_ids=("2023-01",), batch_size=2,
    )
    next(reader)
    with pytest.raises(ProviderExecutionError, match="未完整消费"):
        group.assert_complete()
    reader.close()


def test_minute_causal_group_rejects_future_month_and_unmapped_column(tmp_path):
    group, _ = _group(tmp_path, _dataset(tmp_path))
    with pytest.raises(RuntimeIntegrityError, match="未允许月份"):
        list(group.iter_partition_batches(columns=("logical_volume",), partition_ids=("2023-03",), batch_size=2))
    with pytest.raises(RuntimeIntegrityError, match="未冻结的逻辑列"):
        list(group.iter_partition_batches(columns=("volume",), partition_ids=("2023-01",), batch_size=2))


def test_minute_causal_group_does_not_bypass_completed_bar_quality(tmp_path):
    dataset = _dataset(tmp_path)
    old = dataset.partitions[0]
    path = tmp_path / old.relative_path
    table = pq.ParquetFile(path).read()
    values = table.column("dt").to_pylist()
    values[0] = datetime(2023, 1, 1, 9, 30)
    table = table.set_column(table.schema.get_field_index("dt"), "dt", pa.array(values))
    pq.write_table(table, path)
    changed = inspect_parquet_partition(
        path, allowed_root=tmp_path, partition_key=old.partition_key,
        logical_start=old.logical_start, logical_end=old.logical_end,
        root_role=old.root_role, source_kind=old.source_kind,
        sort_keys=old.sort_keys, lineage=old.lineage,
    )
    dataset = replace(dataset, partitions=(changed, *dataset.partitions[1:]))
    group, _ = _group(tmp_path, dataset)
    with pytest.raises(ProviderExecutionError, match="completed-bar"):
        list(group.iter_partition_batches(
            columns=("logical_event", "logical_volume"), partition_ids=("2023-01",), batch_size=67,
        ))


def test_minute_causal_descriptor_rejects_changed_physical_source(tmp_path):
    dataset = _dataset(tmp_path)
    path = tmp_path / dataset.partitions[0].relative_path
    table = pq.ParquetFile(path).read()
    index = table.schema.get_field_index("volume")
    values = table.column("volume").to_pylist()
    values[0] += 1
    table = table.set_column(index, "volume", pa.array(values, type=table.schema.field(index).type))
    pq.write_table(table, path)
    with pytest.raises(SnapshotIntegrityError, match="分区来源身份发生漂移"):
        _group(tmp_path, dataset)


def test_real_causal_worker_consumes_two_month_minute_streams(tmp_path):
    from research_pipeline.platform.project_causal_contract import parse_causal_plan
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
    from test_project_operator_causal_outputs import _registry, BUDGET

    minute_root = tmp_path / "minutes"
    dataset = _dataset(minute_root)
    plan = parse_causal_plan({
        "kind": "feature", "output_port": "out", "key_columns": ["event_id"],
        "state_scope": "independent",
        "sources": [{"port": "bars", "request_id": "request-1", "columns": ["value", "obs"],
                     "observation_column": "obs", "available_column": "obs"}],
        "work_items": [{"key_rows": [["A"], ["B"]],
                        "decision_time": "2023-02-01T15:00:00+08:00",
                        "window_start": "2023-01-01T09:00:00+08:00",
                        "window_end": "2023-02-01T15:00:00+08:00",
                        "source_partitions": {"bars": ["2023-01", "2023-02"]}}],
    })
    runtime_input = ProjectRuntimeInput.from_verified(
        ArtifactRef("bars", "data.minute-bars.1m.v1", dataset.reference_id, dataset.reference_id),
        canonical_json({
            "partitioned_dataset": dataset.to_dict(),
            "allowed_roots": {"minute_data": str(minute_root)},
            "column_map": {"value": "volume", "obs": "dt"},
        }).encode(), typed_canonical_hash([part.schema_hash for part in dataset.partitions]),
    )
    registry = _registry(tmp_path / "bundle", "feature", input_type="data.minute-bars.1m.v1")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="causal", run_id="run-causal", attempt_id="attempt", attempt_root=attempt,
        inputs=(runtime_input,), parameters={"causal_plan": plan.to_dict()},
        fixed_clock="2023-04-01T00:00:00+08:00", root_seed=0, budget=BUDGET,
        causal_context={"plan": plan.to_dict(), "inherited_lineage": [],
                        "partition_identities": {"bars": {
                            part.partition_key: [typed_canonical_hash(part.to_dict())]
                            for part in dataset.partitions[:2]
                        }}, "source_timezones": {"bars": "Asia/Shanghai"}},
    )
    rows = pq.ParquetFile(result.outputs[0].path).read().to_pylist()
    assert [row["value"] for row in rows] == [720.0, 720.0]
    assert len(result.causal_facts["records"]) == 2
    assert {row["partition_id"] for row in result.causal_facts["lineage"]} == {"2023-01", "2023-02"}


def test_prepare_minute_causal_input_uses_real_catalog_and_scan_plan(tmp_path):
    from types import SimpleNamespace
    from research_pipeline.catalog import (
        DriftAttestation,
        PolicyContract,
        compile_catalog,
    )
    from synthetic_catalog_fixture import load_synthetic_declarative_catalog as load_default_declarative_catalog
    from research_pipeline.data_plane import admit_query
    from research_pipeline.data_plane.minute_scan import (
        STANDARD_MINUTE_COLUMNS, build_minute_scan_plan, build_minute_partitioned_dataset,
    )
    from research_pipeline.platform.project_causal_contract import CausalSource
    from research_pipeline.runtime.adapters.common import ResearchRunEnvironment
    from research_pipeline.runtime.project_causal_execution import prepare_causal_minute_input
    from test_query_ir_time_ranges import _minute_query, CODE

    declarative = load_default_declarative_catalog()
    catalog = compile_catalog(
        baseline=declarative.baseline,
        expected_baseline_hash=declarative.baseline.content_hash,
        manifest=declarative.manifest,
        contracts=declarative.contracts,
        decisions=declarative.decisions,
        release_root=tmp_path / "catalog-lock",
    )
    binding = catalog.bindings["cn_index.minute_bar.local.v1"]
    drift = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        drift.content_hash,
        True,
    )
    admitted = admit_query(
        _minute_query(as_of="2024-01-02T09:35:00+08:00"),
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )
    minute_root = tmp_path / "minutes"
    path = minute_root / "index/year=2024/month=01/data.parquet"
    path.parent.mkdir(parents=True)
    values = {column: [1.0] * 4 for column in STANDARD_MINUTE_COLUMNS}
    values["code"] = [CODE] * 4
    values["dt"] = [datetime(2024, 1, 2, 9, minute) for minute in (31, 32, 33, 34)]
    pq.write_table(pa.table(values), path)
    scan = build_minute_scan_plan(admitted, source=minute_root / "index", allowed_root=minute_root)
    dataset = build_minute_partitioned_dataset(scan)
    source = CausalSource("bars", "request-1", tuple(admitted.query.field_ids),
                          admitted.event_time_field, admitted.event_time_field)
    context = SimpleNamespace(inputs={"bars": SimpleNamespace(artifact_ref=ArtifactRef(
        "bars", "data.minute-bars.1m.v1", dataset.reference_id, dataset.reference_id,
    ))})
    environment = ResearchRunEnvironment(
        plan_root=tmp_path, manifest={}, admitted_plans={"request-1": admitted},
        database=tmp_path / "not-opened.duckdb", source_databases={}, minute_data_root=minute_root,
        holdout_ledger_anchor=tmp_path, node_parameters={"scan": {
            "request_ids": ["request-1"], "max_source_bytes": 100_000_000,
            "max_batch_bytes": 1_000_000, "max_returned_rows": 100,
            "scope_binding_hash": scan.minute_capability_manifest_hash,
        }}, semantics=None, fixed_clock="2024-01-03T00:00:00+08:00", root_seed=0,
        workers=1, resource_timeout_seconds=None, strategy_spec_hashes={},
        minute_scan_plans={"request-1": scan},
    )
    item, identities, timezone = prepare_causal_minute_input(
        context, environment, source, dataset.to_dict(), admitted, partition_ids=["2024-01"],
    )
    payload = build_causal_minute_descriptor(
        item, invocation={"run_id": "run", "attempt_id": "attempt"}, partition_ids=["2024-01"],
    )
    assert payload["column_map"][admitted.event_time_field] == "dt"
    assert set(identities) == {"2024-01"}
    assert timezone == "Asia/Shanghai"
    changed = replace(dataset, lineage={**dataset.lineage, "admitted_plan_hash": "f" * 64})
    with pytest.raises(RuntimeIntegrityError, match="当前准入扫描计划"):
        prepare_causal_minute_input(
            context, environment, source, changed.to_dict(), admitted, partition_ids=["2024-01"],
        )
