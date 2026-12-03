"""分钟物理计划在准入、持久交接和运行中保持同一范围与预算。"""
from dataclasses import replace
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.application.research_plan import (
    PlanRequirementsMissingError, _admit_minute_scan_plans,
)
from research_pipeline.application.research_plan_store import validate_minute_scan_plans
from research_pipeline.data_plane import QueryIRInvalidError, ProviderExecutionError
from research_pipeline.data_plane.minute_scan import (
    MinuteScanPlan, STANDARD_MINUTE_COLUMNS, build_minute_partitioned_dataset,
)
from research_pipeline.runtime.adapters import minute_data, minute_io
from research_pipeline.runtime.adapters.common import ResearchRunEnvironment
from test_minute_data_plane import _admitted_index_plan


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import duckdb

    def reject(*args, **kwargs):
        raise AssertionError("本组测试禁止数据库连接")

    monkeypatch.setattr(duckdb, "connect", reject)


def _source(root, *, wrong_type=False):
    path = root / "index/year=2024/month=01/data.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([
        (name, pa.string() if name == "code" else pa.timestamp("us") if name == "dt"
         else pa.float32() if wrong_type and name == "open" else pa.float64())
        for name in STANDARD_MINUTE_COLUMNS
    ])
    row = {name: "000300.XSHG" if name == "code" else datetime(2024, 1, 2, 9, 31)
           if name == "dt" else 10.0 for name in STANDARD_MINUTE_COLUMNS}
    pq.write_table(pa.Table.from_pylist([row], schema=schema), path)
    return path


def _request(*, source_bytes=80 * 1024**3):
    admitted = _admitted_index_plan()
    parameters = {
        "request_ids": ["prices"], "max_source_bytes": source_bytes,
        "max_batch_bytes": 123_456, "max_returned_rows": admitted.query.budget.max_rows,
        "scope_binding_hash": admitted.minute_capability_manifest_hash,
    }
    recipe = SimpleNamespace(nodes=(SimpleNamespace(
        node_id="scan", operator_id="data.minute.scan", parameters=parameters,
    ),))
    return admitted, recipe


def _admit(root, *, source_bytes=80 * 1024**3):
    admitted, recipe = _request(source_bytes=source_bytes)
    plans = _admit_minute_scan_plans(recipe, {"prices": admitted}, minute_data_root=root)
    return admitted, recipe, plans["prices"]


def test_admission_requires_actual_minute_root(tmp_path):
    admitted, recipe = _request()
    with pytest.raises(PlanRequirementsMissingError, match="minute-data-root"):
        _admit_minute_scan_plans(recipe, {"prices": admitted}, minute_data_root=None)
    with pytest.raises(ValueError):
        _admit_minute_scan_plans(recipe, {"prices": admitted}, minute_data_root=tmp_path)


def test_admission_checks_actual_footer_schema_and_file_budget(tmp_path):
    _source(tmp_path, wrong_type=True)
    with pytest.raises(ProviderExecutionError, match="schema"):
        _admit(tmp_path)
    path = _source(tmp_path)
    with pytest.raises(QueryIRInvalidError, match="字节上限"):
        _admit(tmp_path, source_bytes=path.stat().st_size - 1)


def test_frozen_plan_roundtrip_keeps_declared_budget_and_visible_end(tmp_path):
    _source(tmp_path)
    admitted, recipe, plan = _admit(tmp_path)
    loaded = MinuteScanPlan.from_dict(json.loads(json.dumps(plan.to_dict())))
    assert loaded == plan
    assert loaded.plan_hash == plan.plan_hash
    assert loaded.budget.max_selected_file_bytes == 80 * 1024**3
    assert loaded.budget.max_batch_bytes == 123_456
    assert plan.visible_end == admitted.query.visible_end_at
    assert plan.visible_end == admitted.query.as_of_instant + timedelta(microseconds=1)
    assert build_minute_partitioned_dataset(loaded).partitions[-1].logical_end == plan.visible_end
    validate_minute_scan_plans(recipe, {"prices": admitted}, {"prices": loaded})
    recipe.nodes[0].parameters["max_batch_bytes"] += 1
    with pytest.raises(ValueError, match="预算不一致"):
        validate_minute_scan_plans(recipe, {"prices": admitted}, {"prices": loaded})


def test_query_visible_end_is_half_open_and_minute_only():
    from research_pipeline.data_plane import DateRangeV1

    query = _admitted_index_plan().query
    assert replace(query, as_of="2024-01-03T00:00:00+08:00").visible_end_at == query.time_range.end_at
    daily = replace(query, time_range=DateRangeV1(query.time_range.start_at.date(),
                    query.time_range.start_at.date()), as_of="2024-01-02", ir_version="query-ir-v1")
    with pytest.raises(QueryIRInvalidError, match="只适用于分钟"):
        _ = daily.visible_end_at


def test_new_process_verifies_frozen_source_and_rejects_drift(tmp_path):
    path = _source(tmp_path)
    _, _, plan = _admit(tmp_path)
    frozen = tmp_path / "scan.json"
    frozen.write_text(json.dumps(plan.to_dict()), encoding="utf-8")
    script = """
import json, sys
from pathlib import Path
import duckdb
duckdb.connect = lambda *a, **k: (_ for _ in ()).throw(AssertionError('禁止数据库连接'))
from research_pipeline.data_plane.minute_scan import MinuteScanPlan, verify_minute_scan_source
plan = MinuteScanPlan.from_dict(json.loads(Path(sys.argv[1]).read_text(encoding='utf-8')))
verify_minute_scan_source(plan, allowed_root=sys.argv[2])
"""
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
           "PYTHONUTF8": "1"}
    command = [sys.executable, "-c", script, str(frozen), str(tmp_path)]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", env=env)
    assert result.returncode == 0, result.stderr
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10_000_000))
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", env=env)
    assert result.returncode != 0
    assert "ProviderExecutionError" in result.stderr


def test_runtime_scan_and_resample_share_plan_without_rebuilding(tmp_path, monkeypatch):
    _source(tmp_path)
    admitted, recipe, plan = _admit(tmp_path)
    environment = ResearchRunEnvironment(
        plan_root=tmp_path, manifest={}, admitted_plans={"prices": admitted},
        database=None, source_databases={}, minute_data_root=tmp_path,
        holdout_ledger_anchor=tmp_path, node_parameters={
            "scan": recipe.nodes[0].parameters, "bars": {"interval_minutes": 1},
        }, semantics=None, fixed_clock=admitted.query.as_of, root_seed=0,
        workers=1, resource_timeout_seconds=None, strategy_spec_hashes={},
        minute_scan_plans={"prices": plan},
    )
    context = SimpleNamespace(environment=environment, node=SimpleNamespace(node_id="scan"))
    assert minute_io._minute_scan_plan_from_environment(context, "prices") is plan
    # 来源核对已由运行入口完成，节点交接只消费冻结对象。
    def reject(*args, **kwargs):
        raise AssertionError("运行节点不能重建扫描计划或重复读取 footer")
    import research_pipeline.data_plane.minute_scan as scan_module
    monkeypatch.setattr(scan_module, "build_minute_scan_plan", reject)
    monkeypatch.setattr(pq, "read_schema", reject)
    monkeypatch.setattr(pq, "ParquetFile", reject)
    monkeypatch.setattr(minute_data, "_external_result", lambda context, payload: payload)
    scan = minute_data.execute_data_minute_scan_v1(context)
    context.node.node_id = "bars"
    monkeypatch.setattr(minute_data, "_input_external_payload", lambda *args: scan)
    bars = minute_data.execute_research_bars_minute_resample_v1(context)
    assert bars["partitioned_dataset"] == scan["partitioned_dataset"]
    assert minute_io._minute_scan_plan_from_environment(context, "prices") is plan


def test_cli_admission_and_workspace_accept_same_minute_root():
    from research_pipeline.cli.parser import build_parser

    parser = build_parser()
    admit = parser.parse_args(["package", "admit", "--package", "p", "--minute-data-root", "m"])
    workspace = parser.parse_args(["workspace", "execute", "--workspace", "w",
                                   "--catalog-lock", "c", "--minute-data-root", "m"])
    assert admit.minute_data_root == workspace.minute_data_root == "m"


@pytest.mark.parametrize("different_budget", [False, True])
def test_multiple_scans_share_one_metadata_read_and_frozen_plan(tmp_path, monkeypatch, different_budget):
    import research_pipeline.data_plane.minute_scan as scan_module

    _source(tmp_path)
    admitted, recipe = _request()
    first = recipe.nodes[0]
    second_parameters = dict(first.parameters)
    if different_budget:
        second_parameters.update(max_source_bytes=64 * 1024**3, max_batch_bytes=100_000)
    second = SimpleNamespace(node_id="scan_b", operator_id="data.minute.scan", parameters=second_parameters)
    recipe.nodes = (first, second)
    original = scan_module.build_minute_scan_plan
    calls = []
    def counted(*args, **kwargs):
        calls.append(kwargs["budget"])
        return original(*args, **kwargs)
    monkeypatch.setattr(scan_module, "build_minute_scan_plan", counted)
    plans = _admit_minute_scan_plans(recipe, {"prices": admitted}, minute_data_root=tmp_path)
    assert len(calls) == 1
    assert set(plans) == {"prices"}
    plan = plans["prices"]
    assert plan.budget.max_batch_bytes == (100_000 if different_budget else 123_456)
    assert plan.budget.max_selected_file_bytes == (64 if different_budget else 80) * 1024**3
    validate_minute_scan_plans(recipe, {"prices": admitted}, plans)
    recipe.nodes = tuple(reversed(recipe.nodes))
    validate_minute_scan_plans(recipe, {"prices": admitted}, plans)
    context = SimpleNamespace(environment=ResearchRunEnvironment(
        plan_root=tmp_path, manifest={}, admitted_plans={"prices": admitted},
        database=None, source_databases={}, minute_data_root=tmp_path,
        holdout_ledger_anchor=tmp_path, node_parameters={"scan": first.parameters, "scan_b": second.parameters},
        semantics=None, fixed_clock=admitted.query.as_of, root_seed=0,
        workers=1, resource_timeout_seconds=None, strategy_spec_hashes={}, minute_scan_plans=plans,
    ), node=SimpleNamespace(node_id="scan"))
    assert minute_io._minute_scan_plan(context)[1] is plan
    context.node.node_id = "scan_b"
    assert minute_io._minute_scan_plan(context)[1] is plan


@pytest.mark.parametrize("fault", ["file_budget", "row_budget", "capability"])
def test_shared_scan_checks_each_node_contract(tmp_path, fault):
    path = _source(tmp_path)
    admitted, recipe = _request()
    parameters = dict(recipe.nodes[0].parameters)
    if fault == "file_budget":
        parameters["max_source_bytes"] = path.stat().st_size - 1
        message = "字节上限"
    elif fault == "row_budget":
        parameters["max_returned_rows"] = admitted.query.budget.max_rows - 1
        message = "返回行预算"
    else:
        parameters["scope_binding_hash"] = "0" * 64
        message = "能力 manifest"
    recipe.nodes = (*recipe.nodes, SimpleNamespace(
        node_id="scan_b", operator_id="data.minute.scan", parameters=parameters,
    ))
    with pytest.raises(ValueError, match=message):
        _admit_minute_scan_plans(recipe, {"prices": admitted}, minute_data_root=tmp_path)


def test_spawn_transport_preserves_restored_minute_environment(tmp_path):
    from research_pipeline.runtime.dag_parallel import require_spawn_environment

    _source(tmp_path)
    admitted, recipe, plan = _admit(tmp_path)
    manifest = {"minute_data_root": str(tmp_path),
                "minute_scan_plans": {"prices": plan.to_dict()}}
    environment = ResearchRunEnvironment(
        plan_root=tmp_path / "plan", manifest=manifest,
        admitted_plans={"prices": admitted}, database=None, source_databases={},
        minute_data_root=tmp_path, holdout_ledger_anchor=tmp_path / "holdout",
        node_parameters={"scan": recipe.nodes[0].parameters}, semantics=None,
        fixed_clock=admitted.query.as_of, root_seed=17, workers=2,
        resource_timeout_seconds=120, strategy_spec_hashes={},
        minute_scan_plans={"prices": MinuteScanPlan.from_dict(manifest["minute_scan_plans"]["prices"])},
    )
    transport = tmp_path / "environment.bin"
    transport.write_bytes(require_spawn_environment(environment))
    script = """
import pickle, sys
from pathlib import Path
from types import SimpleNamespace
import duckdb
duckdb.connect = lambda *a, **k: (_ for _ in ()).throw(AssertionError('禁止数据库连接'))
from research_pipeline.runtime.adapters.minute_io import _minute_scan_plan_from_environment
from research_pipeline.data_plane.minute_scan import verify_minute_scan_source
environment = pickle.loads(Path(sys.argv[1]).read_bytes())
plan = _minute_scan_plan_from_environment(SimpleNamespace(environment=environment), 'prices')
assert plan.to_dict() == environment.manifest['minute_scan_plans']['prices']
assert str(environment.minute_data_root) == environment.manifest['minute_data_root']
assert plan.admitted_plan_hash == environment.admitted_plans['prices'].plan_hash
assert environment.node_parameters['scan']['max_batch_bytes'] == plan.budget.max_batch_bytes
assert environment.root_seed == 17 and environment.workers == 2
assert environment.resource_timeout_seconds == 120
verify_minute_scan_source(plan, allowed_root=environment.minute_data_root)
"""
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    result = subprocess.run([sys.executable, "-c", script, str(transport)],
                            capture_output=True, text=True, env=env)
    assert result.returncode == 0, result.stderr


def test_archived_minute_admission_and_runtime_require_frozen_physical_root(tmp_path):
    from argparse import Namespace
    from research_pipeline.application.research_run import _validate_frozen_input_source
    from research_pipeline.data_plane import SnapshotIntegrityError
    from research_pipeline.data_plane.archived_inputs import (
        admit_archived_queries, load_archived_input_manifest,
    )
    from test_archived_inputs import _minute_case

    catalog, original, manifest, budget, root = _minute_case(tmp_path)
    admitted, _, _ = admit_archived_queries(
        {"minute": original.query}, catalog=catalog, manifest=manifest,
        execution_budgets={"minute": budget},
    )
    parameters = {
        "request_ids": ["minute"], "max_source_bytes": 80 * 1024**3,
        "max_batch_bytes": 123_456, "max_returned_rows": original.query.budget.max_rows,
        "scope_binding_hash": original.minute_capability_manifest_hash,
    }
    recipe = SimpleNamespace(nodes=(SimpleNamespace(
        operator_id="data.minute.scan", parameters=parameters,
    ),))
    plans = _admit_minute_scan_plans(
        recipe, admitted, minute_data_root=root, input_snapshot_manifest=manifest,
    )
    assert plans["minute"].admitted_plan_hash == admitted["minute"].plan_hash
    assert plans["minute"].budget.max_batch_bytes == 123_456
    other_root = tmp_path / "other-minute"
    shutil.copytree(root, other_root)
    with pytest.raises(SnapshotIntegrityError, match="扫描根"):
        _admit_minute_scan_plans(recipe, admitted, minute_data_root=other_root,
                               input_snapshot_manifest=manifest)
    path = tmp_path / "input-snapshot-manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    frozen = {"input_snapshot_manifest": load_archived_input_manifest(manifest)}
    args = Namespace(input_snapshot_manifest=path, minute_data_root=root)
    _validate_frozen_input_source(args, frozen)
    args.minute_data_root = other_root
    with pytest.raises(ValueError, match="冻结分钟来源"):
        _validate_frozen_input_source(args, frozen)
