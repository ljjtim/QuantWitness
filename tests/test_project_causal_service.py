"""真实列式快照通过 Runtime 项目节点调度、键批和核心提交。"""

from dataclasses import replace
from datetime import date
import json
import shutil
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane import build_dataset_artifact_ref, build_logical_snapshot, publish_parquet_snapshot
from research_pipeline.data_plane.query_ir import QueryPurpose, DateRangeV1
from research_pipeline.data_plane.revision import SourceRevision, SourceFileEvidence
from research_pipeline.data_plane.temporal import TemporalSelectionPlan, SelectionClock, VisibilityFilter
from research_pipeline.platform.immutable_files import remove_tree
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.operator_runtime import RuntimeNodeContext, RuntimeNodeValue

from test_project_causal_admission import _admitted, _query
from test_project_operator_causal_outputs import _registry, _plan, BUDGET


@pytest.mark.parametrize("kind,wrong_binding,mode", [("feature", False, "ok"), ("label", False, "ok"), ("feature", True, "ok"), ("feature", False, "session"), ("feature", False, "carry"), ("feature", False, "carry-failure"), ("feature", False, "commit-failure"), ("feature", False, "resource-failure")])
def test_runtime_causal_node_uses_real_snapshot_and_bounded_key_batches(
    tmp_path,
    kind,
    wrong_binding,
    mode,
    monkeypatch,
):
    from research_pipeline.extensions import ParameterSpec, ParameterType
    registry = _registry(tmp_path / "extension", kind,
        behavior="state" if mode.startswith("carry") else "ok", input_type="data.columnar-bundle.v1",
        extra_parameters=(ParameterSpec("worker_lifecycle", ParameterType.STRING),) if mode == "session" else ())
    causal = _plan(kind, state_scope="carry" if mode.startswith("carry") else "independent", key_count=8193)
    query = replace(_query(QueryPurpose.FEATURE if kind == "feature" else QueryPurpose.LABEL),
                    field_ids=("code", "obs", "available", "value"),
                    time_range=DateRangeV1(date(2026, 1, 1), date(2026, 1, 31)), as_of="2026-01-31")
    types = (("code", "string"), ("obs", "timestamp[ns, tz=+08:00]"),
             ("available", "timestamp[ns, tz=+08:00]"), ("value", "float64"))
    base = _admitted()
    admitted = replace(base, query=query, columns=tuple((name, name) for name in query.field_ids),
                       field_types=types, field_nullables=tuple((name, False) for name in query.field_ids),
                       primary_key=("code", "obs"), event_time_field="obs",
                       temporal_selection=TemporalSelectionPlan(SelectionClock("query_as_of"), "obs",
                           query.field_ids, query.field_ids, types, "Asia/Shanghai", VisibilityFilter("available", True)))
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    times = pd.to_datetime(["2026-01-02T09:30:00+08:00", "2026-01-02T10:00:00+08:00",
                            "2026-01-02T10:20:00+08:00", "2026-01-02T10:40:00+08:00",
                            "2026-01-02T11:30:00+08:00"])
    table = pa.table({"code": ["A"] * 5, "obs": times, "available": times, "value": [1., 2., 4., 10., 999.]})
    logical = build_logical_snapshot(admitted,
        source_revisions=(SourceRevision("fixture", "parquet", (SourceFileEvidence("fixture.parquet", 1, 1),), "schema", None, "metadata"),),
        output_schema=table.schema, provider_version="fixture", compiler_version="fixture")
    snapshot = publish_parquet_snapshot(batches=table.to_batches(max_chunksize=2), schema=table.schema,
                                        plan=admitted, logical_snapshot=logical, root=staging / "data")
    reference = build_dataset_artifact_ref(snapshot, allowed_root=staging / "data")
    (staging / "result.json").write_text(json.dumps({"data_bundle": {"references": {"request-1": reference.to_dict()},
        "admitted_plan_hashes": {"request-1": "a" * 64 if wrong_binding else admitted.plan_hash}}}), encoding="utf-8")
    data_commit = store.commit(staging, artifact_name="bars", artifact_type="data.columnar-bundle.v1")
    token = registry.project_token(f"research.test.causal-{kind}", "1.0.0")
    node = SimpleNamespace(node_id="project", implementation_id=token.implementation_id, resource_budget=BUDGET)
    work = tmp_path / "work"
    work.mkdir()
    context = RuntimeNodeContext(node, {"bars": RuntimeNodeValue.external(data_commit)}, work,
                                 store, 0, "2026-02-01T00:00:00+08:00", BUDGET, None, None)
    runner = ProjectNodeRunner(
        project_registry=registry, project_parameters_by_node={"project": {"causal_plan": causal.to_dict()}})
    if mode == "session":
        runner.project_parameters_by_node["project"]["worker_lifecycle"] = "stateless_session"
    if wrong_binding:
        from research_pipeline.runtime.errors import RuntimeIntegrityError
        with pytest.raises(RuntimeIntegrityError, match="准入计划身份不一致"):
            runner.execute_project_node(node_context=context, run_id="run", attempt_id="attempt",
                node_execution_id="execution", environment=SimpleNamespace(admitted_plans={"request-1": admitted}))
        assert not [path for path in work.glob("causal-*") if path.is_dir()]
        return
    from research_pipeline.runtime import project_causal_execution
    from research_pipeline.runtime.contracts import ResourceBudget

    remaining = iter((9, 6))
    observed = []
    original = project_causal_execution.execute_project_worker_attempt

    def remaining_budget(node_context):
        return ResourceBudget(
            node_context.effective_resource_budget.memory_bytes,
            node_context.effective_resource_budget.cpu_slots,
            node_context.effective_resource_budget.temp_bytes,
            next(remaining, 6),
        )

    def capture_budget(**kwargs):
        observed.append(kwargs["budget"].wall_seconds)
        if len(observed) == 2 and mode.startswith("carry"):
            assert kwargs["state_in"].path.is_file()
            assert (work / "causal-000000").is_dir()
            if mode == "carry-failure":
                raise RuntimeError("后续批次失败")
        return original(**kwargs)

    monkeypatch.setattr(RuntimeNodeContext, "remaining_resource_budget", remaining_budget)
    monkeypatch.setattr(
        project_causal_execution,
        "execute_project_worker_attempt",
        capture_budget,
    )
    if mode in {"commit-failure", "resource-failure"}:
        def reject(*args, **kwargs):
            raise RuntimeError("交接验收失败")
        if mode == "commit-failure":
            monkeypatch.setattr(store, "commit", reject)
        else:
            from research_pipeline.runtime import resource_governor
            monkeypatch.setattr(resource_governor, "_require_sampled_resources", reject)
    if mode.endswith("failure"):
        with pytest.raises(RuntimeError):
            runner.execute_project_node(node_context=context, run_id="run", attempt_id="attempt",
                node_execution_id="execution", environment=SimpleNamespace(admitted_plans={"request-1": admitted}))
        assert (work / "causal-000000").is_dir()
        assert not (work / "causal-handoffs.jsonl").exists()
        if mode == "carry-failure":
            assert (work / "causal-000000" / "outputs" / "state.json").is_file()
            assert (work / "causal-000001").is_dir()
        return
    result = runner.execute_project_node(node_context=context, run_id="run", attempt_id="attempt",
                                          node_execution_id="execution", environment=SimpleNamespace(admitted_plans={"request-1": admitted}))
    commit = result.values["out"].external_commit
    path = store.objects_root / commit.semantic_hash
    files = tuple(name for name in commit.files if name.endswith(".parquet"))
    assert [path.name for path in work.glob("causal-*") if path.is_dir()] == (["causal-000001"] if mode == "carry" else [])
    handoffs = [json.loads(line) for line in (work / "causal-handoffs.jsonl").read_text().splitlines()]
    assert len(handoffs) == (1 if mode == "carry" else 2) and all(item["task_completed"] for item in handoffs)
    assert observed == [9, 6]
    result_table = pq.ParquetFile(path / files[0]).read()
    assert result_table.num_rows == 8193
    assert set(result_table.column("value").to_pylist()) == {3.0 if kind == "feature" else 6.0}
    keys = result_table.select(list(causal.key_columns)).to_pylist()
    actual_keys = [tuple(row[name] for name in causal.key_columns) for row in keys]
    expected_keys = {tuple(row) for item in causal.work_items for row in item.key_rows}
    assert len(actual_keys) == len(set(actual_keys)) == 8193
    assert set(actual_keys) == expected_keys
    facts = result_table.to_pandas()
    if kind == "feature":
        assert facts[["max_source_observation_time", "max_source_available_time", "decision_time"]].notna().all().all()
        assert (facts["max_source_observation_time"] <= facts["decision_time"]).all()
        assert (facts["max_source_available_time"] <= facts["decision_time"]).all()
    else:
        assert facts[["decision_time", "first_actual_observation_time", "last_actual_observation_time", "available_time"]].notna().all().all()
        assert (facts["first_actual_observation_time"] > facts["decision_time"]).all()
        assert (facts["last_actual_observation_time"] >= facts["first_actual_observation_time"]).all()
        assert (facts["available_time"] >= facts["last_actual_observation_time"]).all()
    assert parse_causal_plan(causal.to_dict()) == causal
    # 同一正式输出进入 Result，移走运行目录后仍可读取。
    from test_result_bundle import _runtime_fixture, _spec, _proof, _data_reference, HASH_A, HASH_B, HASH_C, HASH_D
    from research_pipeline.results import ResultAssembler, ResultSpec, ResultTableSpec
    run_root, result_root, _ = _runtime_fixture(tmp_path / "result-chain")
    imported_store = ExternalArtifactStore(run_root / "external-artifacts")
    imported_stage = imported_store.prepare()
    target = imported_stage / "out"
    target.mkdir()
    shutil.copyfile(path / files[0], target / "data.parquet")
    imported = imported_store.commit(imported_stage, artifact_name="out", artifact_type=commit.artifact_type)
    record_path = run_root / "operator-dag-run.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["outputs"]["statistics"]["out"] = imported.artifact_ref.to_dict()
    record_path.write_text(json.dumps(record), encoding="utf-8")
    spec = ResultSpec.build((*_spec().tables, ResultTableSpec("causal", "diagnostic", "statistics", "out",
                           commit.artifact_type, "research.causal-time.project.out.v2", "out")))
    _, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B, plan_hash=HASH_C,
        result_spec=spec, catalog_hashes={"prices": HASH_D}, data_references={"prices": _data_reference()},
        metric_proofs=(_proof(),), implementation_manifest_hash=HASH_A,
        claim_level="research_observation", formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "research_observation"},
    )
    remove_tree(run_root)
    from research_pipeline.results import load_result_context
    assert load_result_context(directory).claim_level == "research_observation"
