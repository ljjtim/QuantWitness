"""真实项目 bundle/Worker/提交及逐行因果复核的正反例。"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import shutil
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.extensions import (
    OperatorSpec, ParameterSpec, ParameterType, PortSpec,
    build_admitted_operator_registry, compile_project_operator_bundle, project_source_hash,
)
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.results.store import ResultSnapshot
from research_pipeline.runtime import RuntimeIntegrityError, RuntimeWorkerError
from research_pipeline.runtime.contracts import ResourceBudget
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.project_operator_runtime import ProjectRuntimeInput, execute_project_worker_attempt


BUDGET = ResourceBudget(3 * 1024 * 1024 * 1024, 1, 128 * 1024 * 1024, 30)


def _plan(kind="feature", state_scope="independent", key_count=2):
    return parse_causal_plan({
        "kind": kind, "output_port": "out", "key_columns": ["event_id"] if kind == "feature" else ["event_id", "relative_session"],
        "state_scope": state_scope,
        "sources": [{"port": "bars", "request_id": "request-1", "columns": ["value", "obs", "available"],
                     "observation_column": "obs", "available_column": "available"}],
        "work_items": [{"key_rows": [[f"event-{index}"] if kind == "feature" else [f"event-{index}", 1] for index in range(key_count)],
                        "decision_time": "2026-01-02T10:00:00+08:00",
                        "window_start": "2026-01-02T09:00:00+08:00" if kind == "feature" else "2026-01-02T10:00:00+08:00",
                        "window_end": "2026-01-02T10:00:00+08:00" if kind == "feature" else "2026-01-02T11:00:00+08:00",
                        "source_partitions": {"bars": ["2026-01"]}}],
    })


def _registry(
    root: Path,
    kind,
    behavior="ok",
    *,
    input_type="data.columnar-bundle.v1",
    project_id: str | None = None,
    return_bundle: bool = False,
    extra_parameters=(),
):
    source = root / "source"
    source.mkdir(parents=True)
    artifact_type = "research.feature-set.v1" if kind == "feature" else "research.label.v1"
    aggregation = "sum(values)" if kind == "feature" else "max(values) - min(values)"
    read = "values = [value for batch in inputs[0].iter_batches(columns=('value',), batch_size=2) for value in batch.column('value').to_pylist()]"
    if behavior == "future":
        read = "values = [value for batch in inputs[0].iter_batches(columns=('value',), window_end='2026-01-02T11:30:00+08:00') for value in batch.column('value').to_pylist()]"
    if behavior == "no-trace":
        read = "values = [0]"
    mutation = {
        "forged": "rows[0]['decision_time'] = '2026-01-02T10:00:00+08:00'",
        "missing-key": "rows.pop()",
        "duplicate-key": "rows.append(dict(rows[0]))",
    }.get(behavior, "pass")
    state = """
    state_path = output_root / 'state.json'
    state_path.write_text('{"aggregate": 42}', encoding='utf-8')
    return {'outputs': output, 'state': commit(state_path, 'runtime_state', 'runtime.project-state')}
""" if behavior == "state" else "    return output\n"
    (source / "operator.py").write_text(f'''import hashlib
import pyarrow as pa
import pyarrow.parquet as pq

def commit(path, port, artifact_type):
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for block in iter(lambda: handle.read(65536), b''):
            digest.update(block)
    return {{'port': port, 'artifact_type': artifact_type, 'relative_path': path.name,
            'content_hash': digest.hexdigest(), 'schema_hash': hashlib.sha256(b'project-output-schema').hexdigest(),
            'byte_size': path.stat().st_size}}

def run(context, inputs, output_root):
    assert not hasattr(inputs[0], 'path') and not hasattr(inputs[0], 'source_root')
    {read}
    plan = context.parameters['causal_plan']
    rows = [dict(zip(plan['key_columns'], key)) for key in plan['work_items'][0]['key_rows']]
    for row in rows:
        row['value'] = {aggregation}
    {mutation}
    target = output_root / 'values.parquet'
    pq.write_table(pa.Table.from_pylist(rows), target)
    output = commit(target, 'out', '{artifact_type}')
{state}''', encoding="utf-8")
    spec = OperatorSpec.build(
        operator_id=f"research.test.causal-{kind}", operator_version="1.0.0",
        input_ports=(PortSpec("bars", input_type),),
        output_ports=(PortSpec("out", artifact_type),),
        parameters=(ParameterSpec("causal_plan", ParameterType.JSON), *extra_parameters), strategy_roles=(),
        resource_profile=BUDGET.to_dict(), determinism_mode="deterministic", seed_policy="none",
        code_hash=project_source_hash(source), pit_capabilities=("pit.as_of.v1",),
    )
    builtin = build_mainline_operator_registry()
    bundle = compile_project_operator_bundle(source_root=source, output_root=root / "bundles",
        project_id=project_id or f"causal-{kind}-fixture", operator_spec=spec, entry_module="operator", entry_function="run",
        dependency_lock={"pyarrow": pa.__version__}, registered_operator_specs=builtin.operator_specs)
    if return_bundle:
        return bundle
    return build_admitted_operator_registry((bundle,), builtin_registry=builtin)


def _input(root, *, source_times=None):
    store = ExternalArtifactStore(root)
    staging = store.prepare()
    times = source_times if source_times is not None else pd.to_datetime([
        "2026-01-02T09:30:00+08:00", "2026-01-02T10:00:00+08:00",
        "2026-01-02T10:20:00+08:00", "2026-01-02T10:40:00+08:00",
        "2026-01-02T11:30:00+08:00"])
    table = pa.table({"value": [1., 2., 4., 10., 999.], "obs": times, "available": times})
    pq.write_table(table.slice(0, 2), staging / "part-0.parquet")
    pq.write_table(table.slice(2), staging / "part-1.parquet")
    commit = store.commit(staging, artifact_name="bars", artifact_type="data.columnar-bundle.v1")
    verified = store.verify(commit.semantic_hash)
    artifact = verified.artifact_ref
    runtime_input = ProjectRuntimeInput.from_verified(artifact, b"", typed_canonical_hash(dict(verified.schema_hashes)),
        source_root=store.objects_root / verified.semantic_hash, files=verified.files)
    return runtime_input, verified.semantic_hash


def _execute(root, registry, runtime_input, identity, plan, *, lineage=(), state=None):
    root.mkdir(parents=True)
    return execute_project_worker_attempt(registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="causal", run_id="run-causal", attempt_id=root.name, attempt_root=root,
        inputs=(runtime_input,), parameters={"causal_plan": plan.to_dict()},
        fixed_clock="2026-01-03T00:00:00+08:00", root_seed=0, budget=BUDGET, state_in=state,
        causal_context={"plan": plan.to_dict(), "inherited_lineage": list(lineage),
                        "partition_identities": {"bars": {"2026-01": [identity]}},
                        "source_timezones": {"bars": "Asia/Shanghai"}})


def _commit_and_verify(root, result):
    output = result.outputs[0]
    store = ExternalArtifactStore(root)
    staging = store.prepare()
    shutil.copyfile(output.path, staging / "values.parquet")
    commit = store.commit(staging, artifact_name="out", artifact_type=output.artifact_type,
        producer_scope="project", core_time_facts=pa.Table.from_pylist(result.causal_facts["records"]),
        causal_time_key_columns=tuple(result.causal_facts["key_columns"]))
    assert store.verify(commit.semantic_hash) == commit
    directory = store.objects_root / commit.semantic_hash
    manifest = SimpleNamespace(artifact_type=output.artifact_type, schema_id="test.causal.rows.v1", files=commit.files)
    snapshot = ResultSnapshot(bundle=SimpleNamespace(tables=(manifest,)), directory=directory,
                              tables={}, support_bytes={})
    # 使用真实 ResultSnapshot 分批读回已提交 Parquet，再进入正式因果 verifier。
    return pq.read_table(directory / "values.parquet").to_pandas()


def test_feature_extension_uses_core_delivered_history_facts(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    result = _execute(tmp_path / "attempt", _registry(tmp_path / "project", "feature"), runtime_input, identity, _plan())
    frame = _commit_and_verify(tmp_path / "committed", result)
    assert frame["value"].tolist() == [3., 3.]
    assert frame["max_source_observation_time"].eq(pd.Timestamp("2026-01-02T10:00:00+08:00")).all()
    assert all(list(ids) == [identity] for ids in frame["source_partition_ids"])


def test_label_extension_uses_core_delivered_horizon_facts(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    result = _execute(tmp_path / "attempt", _registry(tmp_path / "project", "label"), runtime_input, identity, _plan("label"))
    frame = _commit_and_verify(tmp_path / "committed", result)
    assert frame["value"].tolist() == [6., 6.]
    assert frame["first_actual_observation_time"].map(pd.Timestamp).eq(pd.Timestamp("2026-01-02T10:20:00+08:00")).all()
    assert frame["last_actual_observation_time"].map(pd.Timestamp).eq(pd.Timestamp("2026-01-02T10:40:00+08:00")).all()


@pytest.mark.parametrize("behavior", ["forged", "missing-key", "duplicate-key"])
def test_forged_or_ambiguous_time_facts_are_rejected_by_core(tmp_path, behavior):
    runtime_input, identity = _input(tmp_path / "source")
    result = _execute(tmp_path / "attempt", _registry(tmp_path / "project", "feature", behavior), runtime_input, identity, _plan())
    with pytest.raises(RuntimeIntegrityError, match="核心时间"):
        _commit_and_verify(tmp_path / "committed", result)


def test_extension_cannot_read_future_rows_without_self_reporting_time(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    with pytest.raises(RuntimeWorkerError, match="冻结窗口"):
        _execute(tmp_path / "attempt", _registry(tmp_path / "project", "feature", "future"), runtime_input, identity, _plan())


def test_stateless_label_cannot_read_first_row_beyond_frozen_horizon(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    with pytest.raises(RuntimeWorkerError, match="冻结窗口"):
        _execute(tmp_path / "attempt", _registry(tmp_path / "project", "label", "future"), runtime_input, identity, _plan("label"))


def test_causal_state_cannot_carry_out_of_window_label_observation(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    registry = _registry(tmp_path / "project", "label", "state")
    plan = _plan("label", "carry")
    first = _execute(tmp_path / "attempt-1", registry, runtime_input, identity, plan)
    assert first.state is not None
    item = plan.work_items[0]
    second = replace(plan, work_items=(replace(item, decision_time=pd.Timestamp("2026-01-02T10:30:00+08:00"),
                                               window_start=pd.Timestamp("2026-01-02T10:30:00+08:00")),))
    with pytest.raises(RuntimeWorkerError, match="超出当前窗口"):
        _execute(tmp_path / "attempt-2", registry, runtime_input, identity, second,
                 lineage=first.causal_facts["lineage"], state=first.state)


def test_same_clock_many_keys_use_bounded_batches_with_per_key_facts(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    registry = _registry(tmp_path / "project", "feature")
    plan = _plan(key_count=4097)
    frames = []
    worker_calls = 0
    for index, item in enumerate(plan.iter_work_items(max_keys=2048)):
        result = _execute(tmp_path / f"attempt-{index}", registry, runtime_input, identity,
                          replace(plan, work_items=(item,)))
        worker_calls += 1
        frames.append(_commit_and_verify(tmp_path / f"committed-{index}", result))
    assert worker_calls == 3
    frame = pd.concat(frames)
    assert len(frame) == frame["event_id"].nunique() == 4097
    assert frame["value"].eq(3.).all()


def test_extension_without_delivered_trace_cannot_publish_feature(tmp_path):
    runtime_input, identity = _input(tmp_path / "source")
    with pytest.raises(RuntimeWorkerError, match="delivered-row"):
        _execute(tmp_path / "attempt", _registry(tmp_path / "project", "feature", "no-trace"), runtime_input, identity, _plan())


def test_utc_storage_uses_admitted_local_month_at_month_boundary(tmp_path):
    times = pd.date_range("2026-01-01T00:01:00+08:00", periods=5, freq="min").tz_convert("UTC")
    runtime_input, identity = _input(tmp_path / "source", source_times=times)
    plan = _plan()
    item = replace(plan.work_items[0], decision_time=pd.Timestamp("2026-01-01T00:04:00+08:00"),
                   window_start=pd.Timestamp("2026-01-01T00:00:00+08:00"),
                   window_end=pd.Timestamp("2026-01-01T00:04:00+08:00"))
    result = _execute(tmp_path / "attempt", _registry(tmp_path / "project", "feature"),
                      runtime_input, identity, replace(plan, work_items=(item,)))
    frame = _commit_and_verify(tmp_path / "committed", result)
    assert frame["value"].tolist() == [17., 17.]
