"""无数据库的因果Worker会话：批次隔离、数值、时间与进程清理。"""
from dataclasses import replace
import json
from pathlib import Path
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.extensions import (
    OperatorSpec, ParameterSpec, ParameterType, PortSpec,
    build_admitted_operator_registry, compile_project_operator_bundle, project_source_hash,
)
from research_pipeline.runtime.contracts import ResourceBudget
from research_pipeline.runtime.errors import RuntimeIntegrityError, RuntimeWorkerError
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
from research_pipeline.runtime.causal_worker_session import CausalWorkerSession
from test_project_operator_causal_outputs import _input, _plan


pytestmark = pytest.mark.integration

BUDGET = ResourceBudget(3 * 1024**3, 1, 128 * 1024**2, 30)


def _registry(root, kind="feature", behavior="normal", input_type="data.columnar-bundle.v1", static_payload=False):
    source = root / "source"
    source.mkdir(parents=True)
    extra = {
        "normal": "pass",
        "error": "raise ValueError('session_test_error')",
        "sleep": "time.sleep(30)",
        "background": "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); (output_root / 'child.pid').write_text(str(child.pid))",
        "global": "global CALLS; CALLS += 1",
    }[behavior]
    source.joinpath("operator.py").write_text('''import os,sys,time,json,subprocess
import pyarrow as pa
CALLS = 0

def run(context, inputs, output_root):
    EXTRA
    plan = context.parameters['causal_plan']
    values = [value for batch in inputs[0].iter_batches(columns=('value',), batch_size=2) for value in batch.column('value').to_pylist()]
    state_value = 0
    if len(inputs) > 1:
        state_path = output_root.parent / inputs[1].relative_path
        state_value = int(state_path.read_text())
    rows = [dict(zip(plan['key_columns'], key)) for key in plan['work_items'][0]['key_rows']]
    for row in rows:
        row.update(value=sum(values), worker_pid=os.getpid(), calls=CALLS, state_value=state_value)
    table = pa.Table.from_pylist(rows)
    output = output_root.write_batches(port='out', artifact_type='ARTIFACT', relative_path='rows.parquet', schema=table.schema, batches=table.to_batches())
    if plan['state_scope'] == 'carry':
        state = output_root.write_state(relative_path='state.bin', schema_hash='a'*64, chunks=[str(state_value+1).encode()])
        return {'outputs': output, 'state': state}
    return output
'''.replace('    EXTRA', '    '+extra).replace('ARTIFACT', 'research.feature-set.v1' if kind == 'feature' else 'research.label.v1'), encoding="utf-8")
    spec = OperatorSpec.build(
        operator_id=f"research.test.causal-{kind}", operator_version="1.0.0",
        input_ports=(PortSpec("bars", input_type),),
        output_ports=(PortSpec("out", "research.feature-set.v1" if kind == "feature" else "research.label.v1"),),
        parameters=(ParameterSpec("causal_plan", ParameterType.JSON),
                    ParameterSpec("worker_lifecycle", ParameterType.STRING, required=False,
                                  allowed_values=("stateless_session",)),
                    *((ParameterSpec("selection_context", ParameterType.JSON),) if static_payload else ())),
        strategy_roles=(), resource_profile=BUDGET.to_dict(), determinism_mode="deterministic",
        seed_policy="none", code_hash=project_source_hash(source), pit_capabilities=("pit.as_of.v1",),
    )
    builtin = build_mainline_operator_registry()
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=root/"bundles", project_id="worker-session-test",
        operator_spec=spec, entry_module="operator", entry_function="run",
        dependency_lock={"pyarrow": pa.__version__}, registered_operator_specs=builtin.operator_specs,
    )
    return build_admitted_operator_registry((bundle,), builtin_registry=builtin)


def _call(root, registry, runtime_input, identity, plan, *, session=None, opt_in=True,
          budget=BUDGET, state=None, lineage=(), seed=0, static=None):
    root.mkdir()
    payload = plan.to_dict()
    parameters = {"causal_plan": payload}
    if opt_in:
        parameters["worker_lifecycle"] = "stateless_session"
    if static is not None:
        parameters["selection_context"] = static
    return execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="causal", run_id="run-session", attempt_id="attempt", attempt_root=root,
        inputs=(runtime_input,), parameters=parameters,
        fixed_clock="2026-01-03T00:00:00+08:00", root_seed=seed, budget=budget,
        process_slots=6, state_in=state, worker_session=session,
        causal_context={"plan": payload, "inherited_lineage": list(lineage),
                        "partition_identities": {"bars": {"2026-01": [identity]}},
                        "source_timezones": {"bars": "Asia/Shanghai"}},
    )


def _rows(result):
    return pq.read_table(result.outputs[0].path).to_pylist()


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_session_reuses_process_and_preserves_values_and_facts(tmp_path, kind):
    registry = _registry(tmp_path/"extension", kind)
    source, identity = _input(tmp_path/"input")
    plan = _plan(kind, key_count=8193)
    batches = tuple(plan.iter_work_items())
    with CausalWorkerSession(tmp_path/"session") as session:
        first = _call(tmp_path/"first", registry, source, identity, replace(plan, work_items=(batches[0],)), session=session)
        second = _call(tmp_path/"second", registry, source, identity, replace(plan, work_items=(batches[1],)), session=session)
        pid = session.process.pid
        assert len(_rows(first)) == 8192 and len(_rows(second)) == 1
        worker_pid = _rows(first)[0]['worker_pid']
        assert worker_pid == _rows(second)[0]['worker_pid']
        assert worker_pid in {pid, *(child.pid for child in psutil.Process(pid).children(recursive=True))}
        assert first.process_cleanup_status == second.process_cleanup_status == "session_active"
    assert session.cleanup_status == "complete"
    assert not psutil.pid_exists(pid) and not psutil.pid_exists(worker_pid)
    plain = _call(tmp_path/"plain", registry, source, identity, replace(plan, work_items=(batches[1],)), opt_in=False)
    assert second.causal_facts == plain.causal_facts
    assert [r['value'] for r in _rows(second)] == [r['value'] for r in _rows(plain)]


def test_default_worker_does_not_share_module_global_state(tmp_path):
    registry = _registry(tmp_path/"extension", behavior="global")
    source, identity = _input(tmp_path/"input")
    results = [_call(tmp_path/str(i), registry, source, identity, _plan(), opt_in=False) for i in range(2)]
    assert [_rows(r)[0]['calls'] for r in results] == [1, 1]
    assert all(r.process_cleanup_status == "complete" for r in results)


def test_session_rebuilds_window_trace_and_carries_only_explicit_state(tmp_path):
    registry = _registry(tmp_path/"extension")
    source, identity = _input(tmp_path/"input")
    plan = _plan(state_scope="carry")
    with CausalWorkerSession(tmp_path/"session") as session:
        first = _call(tmp_path/"first", registry, source, identity, plan, session=session)
        second = _call(tmp_path/"second", registry, source, identity, plan, session=session,
                       state=first.state, lineage=first.causal_facts['lineage'])
        assert _rows(first)[0]['state_value'] == 0
        assert _rows(second)[0]['state_value'] == 1
    independent = _plan()
    item = replace(independent.work_items[0], window_start=independent.work_items[0].window_end)
    with CausalWorkerSession(tmp_path/"independent") as session:
        first = _call(tmp_path/"wide", registry, source, identity, independent, session=session)
        second = _call(tmp_path/"narrow", registry, source, identity,
                       replace(independent, work_items=(item,)), session=session)
        assert _rows(first)[0]['value'] == 3 and _rows(second)[0]['value'] == 2
        assert second.causal_facts['lineage'][0]['first_observation_time'] != first.causal_facts['lineage'][0]['first_observation_time']


@pytest.mark.parametrize('behavior,seconds,code', [
    ('error', 30, 'session_test_error'), ('sleep', 3, 'heartbeat_timeout'),
    ('background', 30, 'project_worker_session_descendants_remaining'),
])
def test_session_failure_terminates_process_tree(tmp_path, behavior, seconds, code):
    registry = _registry(tmp_path/"extension", behavior=behavior)
    source, identity = _input(tmp_path/"input")
    session = CausalWorkerSession(tmp_path/"session")
    with pytest.raises(RuntimeWorkerError) as caught:
        with session:
            _call(tmp_path/"batch", registry, source, identity, _plan(), session=session,
                  budget=replace(BUDGET, wall_seconds=seconds))
    assert caught.value.error_code == code
    assert session.cleanup_status == "complete"
    assert session.process.poll() is not None
    child = tmp_path/"batch"/"outputs"/"child.pid"
    if child.exists():
        assert not psutil.pid_exists(int(child.read_text()))


def test_session_requires_opt_in_and_rejects_changed_fixed_context(tmp_path):
    registry = _registry(tmp_path/"extension")
    source, identity = _input(tmp_path/"input")
    with CausalWorkerSession(tmp_path/"missing") as session:
        with pytest.raises(RuntimeIntegrityError, match="stateless"):
            _call(tmp_path/"no-opt-in", registry, source, identity, _plan(), session=session, opt_in=False)
        assert session.process is None
    with CausalWorkerSession(tmp_path/"changed") as session:
        _call(tmp_path/"first", registry, source, identity, _plan(), session=session)
        with pytest.raises(RuntimeIntegrityError, match="冻结输入发生变化"):
            _call(tmp_path/"second", registry, source, identity, _plan(), session=session, seed=1)


def test_unknown_worker_lifecycle_is_rejected_before_dispatch(tmp_path):
    with pytest.raises(RuntimeIntegrityError, match="未知的worker_lifecycle"):
        execute_project_worker_attempt(registry=None, implementation_id="unused", node_id="node", run_id="run",
            attempt_id="attempt", attempt_root=tmp_path, inputs=(), parameters={"worker_lifecycle":"stateless_sesion"},
            fixed_clock="2026-01-03T00:00:00+08:00", root_seed=0, budget=BUDGET)


def test_session_resource_limit_terminates_worker(tmp_path):
    registry = _registry(tmp_path/"extension")
    source, identity = _input(tmp_path/"input")
    session = CausalWorkerSession(tmp_path/"session")
    with pytest.raises(RuntimeWorkerError) as caught:
        with session:
            _call(tmp_path/"batch", registry, source, identity, _plan(), session=session,
                  budget=replace(BUDGET, temp_bytes=1))
    assert caught.value.error_code == "project_worker_resource_exceeded"
    assert session.cleanup_status == "complete" and session.process.poll() is not None


def test_formal_causal_node_uses_session_and_keeps_8192_boundary(tmp_path, monkeypatch):
    import test_project_causal_service as service_tests
    from research_pipeline.runtime.execution_service import RuntimeExecutionService

    original_init = RuntimeExecutionService.__init__

    def initialize(self, *args, **kwargs):
        parameters = kwargs.get("project_parameters_by_node", {})
        if "project" in parameters:
            parameters["project"]["worker_lifecycle"] = "stateless_session"
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(RuntimeExecutionService, "__init__", initialize)
    monkeypatch.setattr(service_tests, "_registry", lambda root, kind, **kwargs: _registry(root, kind))
    from research_pipeline.runtime import project_causal_execution
    original_attempt = project_causal_execution.execute_project_worker_attempt
    outputs = []
    def capture_output(**kwargs):
        result = original_attempt(**kwargs)
        # 在核心交接释放工作副本前核对worker批次；正式输出另由主链验收。
        outputs.append(pq.read_table(kwargs['attempt_root']/'outputs'/'rows.parquet'))
        return result
    monkeypatch.setattr(project_causal_execution, 'execute_project_worker_attempt', capture_output)
    service_tests.test_runtime_causal_node_uses_real_snapshot_and_bounded_key_batches(
        tmp_path, "feature", False, "ok", monkeypatch)
    assert not [path for path in (tmp_path/'work').glob('causal-*') if path.is_dir()]
    assert [table.num_rows for table in outputs] == [8192, 1]
    pids = {table.column("worker_pid")[0].as_py() for table in outputs}
    assert len(pids) == 1
    assert not any(psutil.pid_exists(pid) for pid in pids)


def test_session_helper_is_part_of_adapter_identity(monkeypatch):
    from research_pipeline.runtime.project_operator_runtime import project_worker_adapter_hash
    before = project_worker_adapter_hash()
    original = Path.read_bytes

    def changed(path):
        content = original(path)
        return content + b"\n" if path.name == "causal_worker_session.py" else content

    monkeypatch.setattr(Path, "read_bytes", changed)
    assert project_worker_adapter_hash() != before


def test_session_rejects_minute_inputs_before_starting_worker(tmp_path):
    registry = _registry(tmp_path/"extension", input_type="data.minute-bars.v1")
    source, identity = _input(tmp_path/"input")
    with CausalWorkerSession(tmp_path/"session") as session:
        with pytest.raises(RuntimeIntegrityError, match="仅支持非分钟输入"):
            _call(tmp_path/"batch", registry, source, identity, _plan(), session=session)
        assert session.process is None
    assert session.cleanup_status == "complete"


def test_spawn_static_handshake_uses_one_process_and_small_followups(tmp_path, monkeypatch):
    from research_pipeline.runtime.worker_process_session import WorkerProcessSession
    from research_pipeline.extensions.project_bundle import _freeze_payload
    registry = _registry(tmp_path / "extension", static_payload=True)
    source, identity = _input(tmp_path / "input")
    static = _freeze_payload({"universe_by_date": {str(day): [f"S{code}" for code in range(60)] for day in range(241)}})
    original = WorkerProcessSession.dispatch
    sizes, versions = [], []
    def dispatch(self, command, task_path):
        raw = task_path.read_bytes()
        sizes.append(len(raw))
        versions.append(json.loads(raw)["contract_version"])
        return original(self, command, task_path)
    monkeypatch.setattr(WorkerProcessSession, "dispatch", dispatch)
    with CausalWorkerSession(tmp_path / "session") as session:
        results = [_call(tmp_path / f"batch-{index}", registry, source, identity, _plan(), session=session, static=static)
                   for index in range(12)]
        worker_pids = {_rows(result)[0]["worker_pid"] for result in results}
        assert len(worker_pids) == 1
        assert all(_rows(result)[0]["value"] == 3 for result in results)
        assert all(result.causal_facts == results[0].causal_facts for result in results)
    assert max(sizes[1:]) < 1500 and sizes[0] > 80000
    assert versions[1:] == ["project-causal-session-batch-v1"] * 11
    assert not any(psutil.pid_exists(pid) for pid in worker_pids)
    print(f"spawn_batches=12 full_bytes={sizes[0]} followup_bytes={sizes[1:]} total_bytes={sum(sizes)}")
