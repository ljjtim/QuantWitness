"""取消临时空间额度时保持其他预算、实测与恢复身份。"""
from dataclasses import replace
import json
from types import SimpleNamespace
import pytest
from research_pipeline.runtime import ResourceBudget, ResourceCapacity, RuntimeWorkerError
from research_pipeline.runtime.execution_service import _effective_resource_budget
from research_pipeline.runtime.resource_governor import _require_sampled_resources
from research_pipeline.runtime.resource_governor import ResourceVector
from research_pipeline.runtime.resource_pool import _sum_vectors
from research_pipeline.runtime.scheduler import require_node_capacity
from research_pipeline.runtime.errors import RuntimeAdmissionError
from research_pipeline.application import research_run


def test_unlimited_scratch_keeps_other_limits_and_zero_budget():
    original = ResourceBudget(100, 1, 0, 10)
    capacity = ResourceCapacity(100, 1, None, 1)
    effective = _effective_resource_budget(original, capacity=capacity, no_temp_limit=True)
    assert effective == replace(original, temp_bytes=None)
    assert ResourceBudget.from_dict(json.loads(json.dumps(effective.to_dict()))) == effective
    sampler = SimpleNamespace(measurement_status='available', peak_rss_bytes=90, peak_scratch_bytes=10**20,
                              max_processes=1, wall_milliseconds=1)
    reservation = ResourceVector(100, 1, None, 1)
    _require_sampled_resources(sampler, budget=effective, reservation=reservation)
    assert sampler.peak_scratch_bytes == 10**20
    with pytest.raises(RuntimeWorkerError):
        _require_sampled_resources(sampler, budget=original, reservation=reservation)
    sampler.peak_rss_bytes = 101
    with pytest.raises(RuntimeWorkerError):
        _require_sampled_resources(sampler, budget=effective, reservation=reservation)


def test_unlimited_vectors_preserve_memory_cpu_and_finite_pool():
    a, b = ResourceVector(10, 1, None, 1), ResourceVector(20, 1, 50, 1)
    assert a.plus(b).scratch_bytes is None
    assert _sum_vectors([a, b]).scratch_bytes is None
    assert a.fits_within(ResourceVector(100, 4, None, 4))
    assert not a.fits_within(ResourceVector(100, 4, 1000, 4))
    assert not a.fits_within(ResourceVector(5, 4, None, 4))
    with pytest.raises(RuntimeAdmissionError, match='temp_bytes'):
        require_node_capacity(ResourceBudget(10, 1, None, 1), ResourceCapacity(100, 4, 1000, 4))


def test_unlimited_invocation_restores_policy(tmp_path):
    from test_no_node_timeout import research_run as service
    args = SimpleNamespace(plan=str(tmp_path/'plan'), data_db=None, source_db=[], artifact_root=str(tmp_path/'a'),
        run_root=str(tmp_path/'run'), result_store=str(tmp_path/'results'), mode='deterministic_serial', workers=1,
        root_seed=7, clock='2026-10-28T00:00:00+08:00', resource_state_dir=None, resource_memory_bytes=100,
        resource_cpu_slots=1, resource_scratch_bytes=0, no_temp_limit=True)
    service._write_or_verify_runtime_invocation(tmp_path/'run', args)
    loaded = service._load_operator_invocation(tmp_path/'run')
    assert loaded.no_temp_limit is True
    assert service._runtime_resource_capacity(loaded).temp_bytes is None
    args.no_temp_limit = False
    with pytest.raises(ValueError, match='首次调用不一致'):
        service._write_or_verify_runtime_invocation(tmp_path/'run', args)



def test_unlimited_governor_parent_children_persist_and_capacity_identity(tmp_path):
    from research_pipeline.runtime.resource_pool import ResourceGovernor, ResourceGovernorConfig
    from research_pipeline.runtime.errors import RuntimeIntegrityError
    config = ResourceGovernorConfig(tmp_path/'pool', ResourceVector(100, 4, None, 8))
    governor = ResourceGovernor(config)
    parent = governor.acquire(owner_id='parent', vector=ResourceVector(100, 4, None, 8), timeout_seconds=1)
    first = governor.acquire(owner_id='first', vector=ResourceVector(30, 1, None, 2), parent_lease_id=parent.lease_id, timeout_seconds=1)
    second = governor.acquire(owner_id='second', vector=ResourceVector(30, 1, 10**20, 2), parent_lease_id=parent.lease_id, timeout_seconds=1)
    reopened = ResourceGovernor(config)
    assert reopened.config.capacity.scratch_bytes is None
    governor.release(second)
    governor.release(first)
    governor.release(parent)
    with pytest.raises(RuntimeIntegrityError):
        ResourceGovernor(ResourceGovernorConfig(tmp_path/'pool', ResourceVector(100, 4, 1000, 8)))


def test_unlimited_workspace_option_and_cli():
    from research_pipeline.application.runtime_options import RuntimeOptions
    from research_pipeline.application.workspace_flow import normalize_runtime_options, workspace_arguments
    from research_pipeline.cli.parser import build_parser
    assert normalize_runtime_options({'no_temp_limit': True})['no_temp_limit'] is True
    with pytest.raises(ValueError, match="no_temp_limit 必须为布尔值"):
        normalize_runtime_options({'no_temp_limit': 'true'})
    with pytest.raises(ValueError, match="no_temp_limit 必须为布尔值"):
        RuntimeOptions.from_namespace(workspace_arguments(no_temp_limit="true"))
    parser = build_parser()
    args = parser.parse_args(['run', '--no-temp-limit', '--plan', 'plan', '--artifact-root', 'a', '--run-root', 'r', '--result-store', 's', '--clock', '2026-01-01T00:00:00+08:00'])
    assert args.no_temp_limit is True



def test_project_worker_unlimited_temp_retains_output_measurement(tmp_path):
    from test_project_operator_runtime import _registry, BUDGET
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
    registry = _registry(tmp_path/'project', 'directory')
    attempt = tmp_path/'attempt'
    attempt.mkdir()
    outcome = execute_project_worker_attempt(registry=registry,
        implementation_id=next(iter(registry.implementation_identities)), node_id='factor', run_id='run-1',
        attempt_id='attempt-1', attempt_root=attempt, inputs=(), parameters={'value': 1},
        fixed_clock='2026-10-28T00:00:00+08:00', root_seed=0,
        budget=replace(BUDGET, memory_bytes=3 * 1024**3, temp_bytes=None))
    assert len(outcome.outputs) == 1


@pytest.mark.parametrize('unlimited', [False, True])
def test_real_dag_reserves_effective_unlimited_temp_and_rejects_zero(tmp_path, unlimited):
    from test_runtime_operator_dag import _service, _execute_with_actions
    from test_runtime_remediation_integration import _arguments
    from research_pipeline.runtime.resource_pool import ResourceGovernor, ResourceGovernorConfig
    service = _service(resource_capacity=ResourceCapacity(4 * 1024**3, 4, None if unlimited else 1024**2, 1))
    service.no_temp_limit = unlimited
    service.resource_governor = ResourceGovernor(ResourceGovernorConfig(
        tmp_path/'pool', ResourceVector(4 * 1024**3, 4, None if unlimited else 1024**2, 8)))
    service.resource_timeout_seconds = 5
    args = _arguments(tmp_path/'run')
    args['dag'] = replace(args['dag'], nodes=tuple(replace(node,
        resource_budget=replace(node.resource_budget, memory_bytes=3 * 1024**3, temp_bytes=0)) for node in args['dag'].nodes))
    seen = []
    def wrap(action):
        def execute(context):
            seen.append(context.effective_resource_budget.temp_bytes)
            (context.work_dir/'actual-scratch.bin').write_bytes(b'x' * 1024)
            return action(context)
        return execute
    args['actions'] = {key: wrap(action) for key, action in args['actions'].items()}
    if unlimited:
        result = _execute_with_actions(service, **args)
        assert result['status'] == 'succeeded'
        assert seen and all(value is None for value in seen)
        state = service.resource_governor._read_state()
        leases = service.resource_governor._read_history(state)
        assert leases and all(item['vector']['scratch_bytes'] is None for item in leases)
        events = [json.loads(line) for line in (args['run_root']/'events.jsonl').read_text(encoding='utf-8').splitlines()]
        requests = [item['payload']['requested_resources'] for item in events if 'requested_resources' in item['payload']]
        assert requests and all(item['scratch_bytes'] is None for item in requests)
    else:
        with pytest.raises(RuntimeWorkerError):
            _execute_with_actions(service, **args)

def test_runtime_option_factories_return_the_same_defaults():
    from argparse import Namespace

    from research_pipeline.application.runtime_options import RuntimeOptions
    from research_pipeline.application.workspace_flow import workspace_arguments

    defaults = RuntimeOptions.from_mapping({}).to_dict()
    assert RuntimeOptions.from_namespace(Namespace()).to_dict() == defaults
    assert RuntimeOptions.from_namespace(workspace_arguments()).to_dict() == defaults
