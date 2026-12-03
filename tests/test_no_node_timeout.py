"""无限累计时长仍保留资源边界，并随调用冻结恢复。"""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from research_pipeline.runtime import ResourceBudget, ResourceCapacity, RuntimeWorkerError
from research_pipeline.runtime.execution_service import _effective_resource_budget
from research_pipeline.runtime.resource_governor import _require_sampled_resources
from research_pipeline.runtime.resource_governor import ResourceVector
from research_pipeline.application import research_run


def test_unlimited_wall_keeps_memory_and_scratch_admission():
    budget = ResourceBudget(100, 1, 200, 10)
    effective = _effective_resource_budget(budget, capacity=ResourceCapacity(100, 1, 200, 1), no_node_timeout=True)
    assert effective == replace(budget, wall_seconds=0)
    assert budget.wall_seconds == 10
    sampler = SimpleNamespace(measurement_status="available", peak_rss_bytes=90, peak_scratch_bytes=180,
                              max_processes=1, wall_milliseconds=10**9)
    reservation = ResourceVector(memory_bytes=100, cpu_slots=1, scratch_bytes=200, process_slots=1)
    _require_sampled_resources(sampler, budget=effective, reservation=reservation)
    with pytest.raises(RuntimeWorkerError):
        _require_sampled_resources(sampler, budget=budget, reservation=reservation)
    sampler.peak_rss_bytes = 101
    with pytest.raises(RuntimeWorkerError):
        _require_sampled_resources(sampler, budget=effective, reservation=reservation)


def test_unlimited_invocation_restores_and_rejects_policy_change(tmp_path):
    root = tmp_path / "run"
    args = SimpleNamespace(plan=str(tmp_path / "plan"), data_db=str(tmp_path / "unused.duckdb"), source_db=[],
        artifact_root=str(tmp_path / "artifacts"), run_root=str(root), result_store=str(tmp_path / "results"),
        mode="deterministic_serial", workers=1, root_seed=7, clock="2026-10-28T00:00:00+08:00",
        resource_state_dir=str(tmp_path / "resources"), resource_memory_bytes=8*1024**3, resource_cpu_slots=4,
        resource_scratch_bytes=32*1024**3, resource_process_slots=6, resource_timeout_seconds=7200,
        resource_stale_seconds=30.0, no_node_timeout=True)
    research_run._write_or_verify_runtime_invocation(root, args)
    restored = research_run._load_operator_invocation(root)
    assert restored.no_node_timeout is True
    assert restored.resource_timeout_seconds == 7200
    args.no_node_timeout = False
    with pytest.raises(ValueError, match="首次调用不一致"):
        research_run._write_or_verify_runtime_invocation(root, args)


def test_unlimited_dag_delivers_no_deadline_and_zero_effective_wall(tmp_path):
    from test_runtime_operator_dag import _service, _execute_with_actions
    from test_runtime_remediation_integration import _arguments
    service = _service()
    service.no_node_timeout = True
    args = _arguments(tmp_path)
    seen = []
    def wrap(action):
        def run(context):
            assert context.attempt_deadline_monotonic is None
            assert context.remaining_resource_budget().wall_seconds == 0
            seen.append(context.node.node_id)
            return action(context)
        return run
    args["actions"] = {name: wrap(action) for name, action in args["actions"].items()}
    _execute_with_actions(service, **args)
    assert set(seen) == {node.node_id for node in args["dag"].nodes}




def test_project_worker_unlimited_wall_finishes_and_publishes(tmp_path):
    from test_project_operator_runtime import _registry, BUDGET
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
    registry = _registry(tmp_path / "project", "directory")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    outcome = execute_project_worker_attempt(registry=registry,
        implementation_id=next(iter(registry.implementation_identities)), node_id="factor", run_id="run-1",
        attempt_id="attempt-1", attempt_root=attempt, inputs=(), parameters={"value": 1},
        fixed_clock="2026-10-28T00:00:00+08:00", root_seed=0,
        budget=replace(BUDGET, memory_bytes=3 * 1024**3, wall_seconds=0))
    assert len(outcome.outputs) == 1
