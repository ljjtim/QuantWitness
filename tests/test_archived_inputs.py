"""封存输入在无数据库连接下的准入、排序与恢复身份验收。"""
from dataclasses import replace
from datetime import date
import json

import pyarrow as pa
import pytest

from archived_observation_support import _compile, _case, build_archived_observation_fixture

from research_pipeline.catalog import (
    ApprovalDecision, PhysicalBindingContract, compile_catalog,
)
from research_pipeline.data_plane import (
    DataPlaneExecutionBudget, DateRangeV1, QueryPurpose, admit_query,
)
from research_pipeline.data_plane.archived_inputs import (
    ArchivedInputInspector, admit_archived_queries, load_archived_input_manifest,
    materialize_archived_inputs, require_archived_plan_equivalent,
)
from research_pipeline.data_plane.errors import SnapshotIntegrityError


@pytest.fixture(autouse=True)
def _no_database(monkeypatch):
    import duckdb
    import sqlite3
    def forbidden(*args, **kwargs):
        raise AssertionError("归档验收禁止数据库连接")
    monkeypatch.setattr(duckdb, "connect", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)


def test_archived_dataset_admission_sort_publish_and_repeat(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    admitted, estimates, platform = admit_archived_queries({"input": original.query}, catalog=catalog,
        execution_budgets={"input": budget}, manifest=manifest)
    assert admitted["input"].source_profile == "archive_test"
    assert admitted["input"].plan_hash != original.plan_hash
    assert set(platform) == {"catalog_hash", "pit_contract_hash", "drift_proof_hash", "execution_estimates_hash"}
    result, verified = materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "output")
    assert result["database_fingerprints"] == []
    assert verified["input"]["row_count"] == 2
    assert verified["input"]["admitted_plan_hash"] == admitted["input"].plan_hash
    repeated, _ = materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "output")
    assert repeated == result


def test_archived_manifest_resolves_relative_paths_and_freezes_plan(tmp_path):
    _, original, manifest, _ = _case(tmp_path)
    (tmp_path / "old-plan.json").write_text(json.dumps(original.to_dict()), encoding="utf-8")
    manifest["requests"]["input"]["original_plan"] = "old-plan.json"
    manifest["requests"]["input"]["root"] = "inputs"
    path = tmp_path / "sources.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    loaded = load_archived_input_manifest(path)
    assert loaded["requests"]["input"]["original_plan"] == original.to_dict()
    assert loaded["requests"]["input"]["root"] == str((tmp_path / "inputs").resolve())
    assert load_archived_input_manifest(loaded) == loaded


def test_archived_query_change_and_visibility_change_are_rejected(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    changed = replace(original.query, time_range=DateRangeV1(date(2025, 1, 1), date(2025, 2, 15)))
    with pytest.raises(SnapshotIntegrityError, match="逻辑查询"):
        admit_archived_queries({"input": changed}, catalog=catalog, execution_budgets={"input": budget}, manifest=manifest)
    with pytest.raises(SnapshotIntegrityError, match="availability_policy_hash"):
        require_archived_plan_equivalent(original, replace(original, availability_policy_hash="b" * 64))


def test_archived_original_identity_corruption_and_missing_file_rejected(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    manifest["requests"]["input"]["original_plan"]["plan_hash"] = "0" * 64
    with pytest.raises(ValueError, match="QueryPlan hash"):
        load_archived_input_manifest(manifest)
    manifest["requests"]["input"]["original_plan"] = original.to_dict()
    next((tmp_path / "inputs").rglob("*.parquet")).unlink()
    with pytest.raises((SnapshotIntegrityError, ValueError), match="缺失|不存在|文件|损坏"):
        admit_archived_queries({"input": original.query}, catalog=catalog, execution_budgets={"input": budget}, manifest=manifest)


def test_archived_requires_dedicated_binding(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    manifest["requests"]["input"]["binding_id"] = "original"
    with pytest.raises(SnapshotIntegrityError, match="独立"):
        admit_archived_queries({"input": original.query}, catalog=catalog, execution_budgets={"input": budget}, manifest=manifest)



def _minute_case(tmp_path):
    from datetime import datetime
    import pyarrow.parquet as pq
    from synthetic_catalog_fixture import (
        load_synthetic_compiled_catalog,
        load_synthetic_declarative_catalog as load_default_declarative_catalog,
    )
    from research_pipeline.catalog import DriftAttestation, PolicyContract
    from research_pipeline.data_plane import (
        QUERY_IR_V2_VERSION,
        InstantRangeV2,
        QueryBudget,
        QueryIR,
        SortKey,
        UniverseSelection,
    )
    from research_pipeline.data_plane.minute_scan import build_minute_scan_plan, build_minute_partitioned_dataset

    base = load_synthetic_compiled_catalog()
    ds = base.datasets["cn_equity.minute_bar"]
    query = QueryIR(
        ds["dataset_id"],
        int(ds["dataset_version"]),
        tuple(str(item) for item in ds["fields"]),
        QueryPurpose.FEATURE,
        InstantRangeV2(
            datetime.fromisoformat("2024-01-02T09:31:00+08:00"),
            datetime.fromisoformat("2024-01-05T15:01:00+08:00"),
        ),
        UniverseSelection(("000001.XSHE",)),
        (),
        tuple(SortKey(str(f)) for f in ds["primary_key"]),
        QueryBudget(10_000, 10_000_000),
        adjustment="raw",
        as_of="2024-01-05T15:01:00+08:00",
        ir_version=QUERY_IR_V2_VERSION,
    )
    original_binding = next(b for b in base.bindings.values() if b["dataset_id"] == query.dataset_id)
    drift = PolicyContract(**dict(base.policies[original_binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        base.catalog_hash, original_binding["binding_id"], original_binding["source_profile"],
        original_binding["environment"], original_binding["expected_schema_revision"],
        original_binding["expected_schema_revision"], drift.content_hash, True,
    )
    original = admit_query(query, catalog=base, binding=original_binding, attestation=attestation)
    root = tmp_path / "minute"
    file = root / "stock/year=2024/month=01/data.parquet"
    file.parent.mkdir(parents=True)
    data = {"code": pa.array(["000001.XSHE"]), "dt": pa.array([datetime(2024, 1, 2, 9, 31)], type=pa.timestamp("us"))}
    for field in ("open", "high", "low", "close", "volume", "money", "avg"):
        data[field] = pa.array([100.0])
    table = pa.table(data)
    pq.write_table(table, file)
    scan = build_minute_scan_plan(original, source=root / "stock", allowed_root=root)
    reference = build_minute_partitioned_dataset(scan)
    entry = {"kind": "minute", "original_plan": original.to_dict(), "root": str(root),
        "reference": reference.to_dict(), "binding_id": "archive.minute"}
    manifest = {"contract_version": "archived-input-manifest-v1", "requests": {"minute": entry}}
    inspector = ArchivedInputInspector(entry, source_profile="archive_minute", environment=original.environment,
        object_name=original.object_name)
    inventory = inspector.observe_current_schema(original.object_name)
    binding = PhysicalBindingContract(**{**dict(original_binding), "binding_id": "archive.minute",
        "source_profile": "archive_minute", "expected_schema_revision": inventory.schema_revision})
    declaration = load_default_declarative_catalog()
    catalog = compile_catalog(baseline=declaration.baseline, expected_baseline_hash=declaration.baseline.content_hash,
        manifest=declaration.manifest, contracts=(*declaration.contracts, binding),
        decisions=(*declaration.decisions, ApprovalDecision("physical_binding", binding.binding_id, binding.content_hash,
            "approved", "合成归档分钟来源", (), "test", "2026-10-01T00:00:00Z")), release_root=tmp_path / "minute-catalog")
    budget = DataPlaneExecutionBudget(256 * 1024 * 1024, 0, 1)
    return catalog, original, manifest, budget, root


def test_archived_minute_admit_rebind_and_scan_matches_frozen_files(tmp_path):
    from research_pipeline.data_plane.archived_inputs import validate_archived_minute_scan
    from research_pipeline.data_plane.minute_scan import build_minute_scan_plan
    from research_pipeline.data_plane.partitioned_artifacts import PartitionedDatasetRef
    catalog, original, manifest, budget, root = _minute_case(tmp_path)
    admitted, estimates, _ = admit_archived_queries({"minute": original.query}, catalog=catalog,
        execution_budgets={"minute": budget}, manifest=manifest)
    scan = build_minute_scan_plan(admitted["minute"], source=root / "stock", allowed_root=root)
    validate_archived_minute_scan(manifest, "minute", scan, root)
    bundle, verified = materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "output")
    reference = PartitionedDatasetRef.from_dict(bundle["references"]["minute"])
    assert reference.lineage["admitted_plan_hash"] == admitted["minute"].plan_hash
    assert reference.lineage["archived_original_plan_hash"] == original.plan_hash
    assert not verified
    assert not (tmp_path / "output").exists()
    with pytest.raises(SnapshotIntegrityError, match="扫描根"):
        validate_archived_minute_scan(manifest, "minute", scan, tmp_path / "different")
    partition = replace(scan.partitions[0], size=scan.partitions[0].size + 1)
    with pytest.raises(SnapshotIntegrityError, match="物理文件"):
        validate_archived_minute_scan(manifest, "minute", replace(scan, partitions=(partition,)), root)


def test_archived_runtime_refuses_sort_over_budget_and_changed_estimate(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    admitted, estimates, _ = admit_archived_queries({"input": original.query}, catalog=catalog,
        execution_budgets={"input": budget}, manifest=manifest)
    estimate = estimates["input"]
    reserved = estimate.execution_memory_bytes - estimate.provider_process_reserve_bytes - 1
    estimates["input"] = replace(estimate, provider_duckdb_memory_bytes=1,
        provider_batch_writer_memory_bytes=reserved)
    with pytest.raises(SnapshotIntegrityError, match="排序超过"):
        materialize_archived_inputs(persist_inputs=True, manifest=manifest, admitted_plans=admitted, execution_estimates=estimates,
            execution_budget=budget, artifact_root=tmp_path / "output")
    estimates["input"] = replace(estimate, object_name="different")
    with pytest.raises(SnapshotIntegrityError, match="预算证据"):
        materialize_archived_inputs(persist_inputs=True, manifest=manifest, admitted_plans=admitted, execution_estimates=estimates,
            execution_budget=budget, artifact_root=tmp_path / "output")



def test_archived_cli_fixture_queries_match_frozen_input(tmp_path):
    from research_pipeline.packages import load_research_package
    from research_pipeline.packages import compile_package_queries
    paths = build_archived_observation_fixture(tmp_path / "fixture")
    compiled = compile_package_queries(load_research_package(paths["package"]))
    admitted, _, _ = admit_archived_queries(dict(zip(compiled.request_ids, compiled.queries, strict=True)),
        catalog=paths["catalog"], execution_budgets={"input": paths["execution_budget"]},
        manifest=paths["input_snapshot_manifest"])
    assert admitted["input"].query == paths["original_plan"].query


def test_archived_resume_skips_completed_request_after_later_failure(tmp_path, monkeypatch):
    from research_pipeline.data_plane.dataset_artifacts import VerifiedDataset
    catalog, original, manifest, budget = _case(tmp_path / "first")
    _, other_original, other_manifest, _ = _case(tmp_path / "second")
    combined = {"contract_version": manifest["contract_version"], "requests": {
        "a": manifest["requests"]["input"], "b": other_manifest["requests"]["input"]}}
    admitted, estimates, _ = admit_archived_queries({"a": original.query, "b": other_original.query},
        catalog=catalog, execution_budgets={"a": budget, "b": budget}, manifest=combined)
    original_iter = VerifiedDataset.iter_batches
    stage = {"resume": False, "first_reads": 0}
    def controlled(self, **kwargs):
        second = any("second" in str(path) for path in self._files)
        if second and not stage["resume"]:
            raise RuntimeError("第二请求中断")
        if not second:
            if stage["resume"]:
                raise AssertionError("已完成请求不能重读排序")
            stage["first_reads"] += 1
        yield from original_iter(self, **kwargs)
    monkeypatch.setattr(VerifiedDataset, "iter_batches", controlled)
    kwargs = dict(manifest=combined, admitted_plans=admitted, execution_estimates=estimates,
        execution_budget=budget, artifact_root=tmp_path / "output")
    with pytest.raises(RuntimeError, match="第二请求"):
        materialize_archived_inputs(persist_inputs=True, **kwargs)
    assert stage["first_reads"] == 1
    stage["resume"] = True
    result, verified = materialize_archived_inputs(persist_inputs=True, **kwargs)
    assert set(result["references"]) == {"a", "b"}
    assert set(verified) == {"a", "b"}


def test_archived_current_catalog_schema_drift_is_not_forged(tmp_path):
    _, original, manifest, budget = _case(tmp_path / "source")
    wrong_catalog = _compile(tmp_path / "wrong", pa.schema([pa.field("other", pa.int64())]))
    with pytest.raises(ValueError, match="schema drift"):
        admit_archived_queries({"input": original.query}, catalog=wrong_catalog,
            execution_budgets={"input": budget}, manifest=manifest)
