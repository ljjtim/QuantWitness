from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from research_pipeline.runtime import (
    CheckpointPolicy,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeIntegrityError,
    RuntimeNodeContext,
    RuntimeNodeValue,
)
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.operator_runtime import RuntimeNodeOutputs
from research_pipeline.runtime.partition_checkpoint import PartitionCheckpointStore
from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
from test_project_operator_partitioned_input import (
    _dataset,
    _registry,
    _runtime_input,
)


def _runner(tmp_path: Path):
    registry = _registry(tmp_path / "project")
    implementation_id = next(iter(registry.implementation_identities))
    runner = ProjectNodeRunner(
        project_registry=registry,
        project_parameters_by_node={"factor": {}},
    )
    node = NodeSpec(
        "factor",
        implementation_id,
        (("bars", "data.minute-bars.v1"),),
        (("analysis", "research.factor-analysis.v1"),),
        ResourceBudget(3 * 1024 * 1024 * 1024, 1, 64 * 1024 * 1024, 10),
        RetryPolicy(2, ("operator_execution_failed",)),
        CheckpointPolicy.REQUIRED,
        PartitionSpec(False),
        configuration_hash="c" * 64,
    )
    return runner, node


def _context(
    root: Path,
    node: NodeSpec,
    dataset,
    *,
    work_name: str,
):
    external = ExternalArtifactStore(root / "external-artifacts")
    runtime_input = _runtime_input(dataset)
    staging = external.prepare()
    (staging / "result.json").write_bytes(runtime_input.content)
    commit = external.commit(
        staging,
        artifact_name="bars",
        artifact_type="data.minute-bars.v1",
    )
    work = root / "work" / work_name
    work.mkdir(parents=True)
    return RuntimeNodeContext(
        node,
        {"bars": RuntimeNodeValue.external(commit)},
        work,
        external,
        0,
        "2026-08-25T00:00:00+08:00",
        node.resource_budget,
        None,
        None,
    )


def _execute(runner, node_context, dataset_root, *, attempt_id: str, lifecycle=None):
    project_inputs = tuple(
        runner._project_input(port, value, node_context.external_store)
        for port, value in sorted(node_context.inputs.items())
    )
    dataset = runner._partitioned_project_dataset(project_inputs)
    result = runner.execute_partitioned_project_node(
        node_context=node_context,
        run_id="run-1",
        attempt_id=attempt_id,
        node_execution_id="d" * 64,
        environment=SimpleNamespace(minute_data_root=dataset_root),
        project_inputs=project_inputs,
        dataset=dataset,
        lifecycle=lifecycle,
    )
    assert isinstance(result, RuntimeNodeOutputs)
    return result


def test_stateful_partition_recovery_reuses_only_continuous_prefix(tmp_path: Path) -> None:
    runner, node = _runner(tmp_path)
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    first_context = _context(tmp_path / "run", node, dataset, work_name="first")
    first = _execute(runner, first_context, dataset_root, attempt_id="first")
    assert set(first.values) == {"observations"}
    first_attempts = sorted(
        path.parent.parent.name
        for path in (first_context.work_dir / "partitions").rglob("result.json")
    )
    assert first_attempts == ["2023-01", "2023-02", "2023-03"]

    checkpoints = (
        first_context.external_store.root.parent
        / "partition-checkpoints"
        / ("d" * 64)
    )
    (checkpoints / "2023-02.json").unlink()

    second_context = _context(tmp_path / "run", node, dataset, work_name="resume")
    resumed = _execute(runner, second_context, dataset_root, attempt_id="resume")
    assert (
        resumed.values["observations"].artifact_ref
        == first.values["observations"].artifact_ref
    )
    rerun_months = sorted(
        path.parent.parent.name
        for path in (second_context.work_dir / "partitions").rglob("result.json")
    )
    assert rerun_months == ["2023-02", "2023-03"]


def test_complete_partition_checkpoints_run_no_workers(tmp_path: Path) -> None:
    runner, node = _runner(tmp_path)
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    first_context = _context(tmp_path / "run", node, dataset, work_name="first")
    _execute(runner, first_context, dataset_root, attempt_id="first")
    second_context = _context(tmp_path / "run", node, dataset, work_name="resume")
    _execute(runner, second_context, dataset_root, attempt_id="resume")
    assert not (second_context.work_dir / "partitions").exists()


def test_monthly_handoff_keeps_only_committed_state_and_bounded_work(tmp_path, monkeypatch):
    """有限空间预算下逐月释放成功副本，下一月只读取正式state。"""
    from research_pipeline.runtime import project_node_runner as module
    runner, node = _runner(tmp_path)
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    context = _context(tmp_path / "run", node, dataset, work_name="bounded")
    original = module.execute_project_worker_attempt
    seen = []

    def execute(**kwargs):
        state = kwargs.get("state_in")
        if state is not None:
            assert state.path.is_relative_to(context.external_store.objects_root)
            assert state.path.is_file()
            assert not list(context.work_dir.glob("partitions/*/attempt-*/inputs/runtime_state/content.bin"))
            assert not [p for p in context.work_dir.glob("partitions/*/attempt-*/outputs/**/*") if p.is_file()]
        seen.append(kwargs["partition_key"])
        return original(**kwargs)

    monkeypatch.setattr(module, "execute_project_worker_attempt", execute)
    from research_pipeline.runtime.artifact_lifecycle import AttemptArtifactLifecycle
    owner = AttemptArtifactLifecycle(context.external_store.root.parent, context.node.node_id,
                                     "bounded", context.external_store)
    _execute(runner, context, dataset_root, attempt_id="bounded", lifecycle=owner)
    assert seen == ["2023-01", "2023-02", "2023-03"]
    reports = list(context.work_dir.glob("partitions/*/attempt-*/artifact-lifecycle.json"))
    assert len(reports) == 3
    import json
    assert all(json.loads(path.read_text())["released_bytes"] > 0 for path in reports)


def test_partition_resource_acceptance_precedes_checkpoint_and_cleanup(tmp_path, monkeypatch):
    from research_pipeline.runtime import project_node_runner as module
    runner, node = _runner(tmp_path)
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    context = _context(tmp_path / "run", node, dataset, work_name="rejected")
    observed = []
    original_sample = module.ResourceUsageSampler._sample
    forced = []

    def sample(sampler, *, force_scratch=False):
        forced.append(force_scratch)
        return original_sample(sampler, force_scratch=force_scratch)

    monkeypatch.setattr(module.ResourceUsageSampler, "_sample", sample)

    def reject(sampler, **kwargs):
        assert forced[-1] is True
        assert sampler.peak_scratch_bytes > 0
        assert list(context.work_dir.glob("partitions/*/attempt-*/outputs/**/*"))
        observed.append(sampler.peak_scratch_bytes)
        raise RuntimeIntegrityError("资源验收拒绝")

    monkeypatch.setattr(module, "_require_sampled_resources", reject)
    with pytest.raises(RuntimeIntegrityError, match="资源验收拒绝"):
        _execute(runner, context, dataset_root, attempt_id="rejected")
    assert observed
    assert not list((tmp_path / "run/partition-checkpoints").glob("*/*.json"))
    assert any(p.is_file() for p in context.work_dir.glob("partitions/*/attempt-*/outputs/**/*"))


def test_partition_workers_share_one_node_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from research_pipeline.runtime import project_node_runner as project_node_runner_module

    runner, node = _runner(tmp_path)
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    node = replace(node, resource_budget=replace(node.resource_budget, wall_seconds=90))
    budgets = iter((60, 30))
    remaining_seconds = 90

    def remaining_budget(context):
        return ResourceBudget(
            context.effective_resource_budget.memory_bytes,
            context.effective_resource_budget.cpu_slots,
            context.effective_resource_budget.temp_bytes,
            remaining_seconds,
        )

    observed = []
    original = project_node_runner_module.execute_project_worker_attempt

    def capture_budget(**kwargs):
        nonlocal remaining_seconds
        observed.append(kwargs["budget"].wall_seconds)
        remaining_seconds = next(budgets, 30)
        return original(**kwargs)

    monkeypatch.setattr(RuntimeNodeContext, "remaining_resource_budget", remaining_budget)
    monkeypatch.setattr(
        project_node_runner_module,
        "execute_project_worker_attempt",
        capture_budget,
    )
    context = _context(tmp_path / "run", node, dataset, work_name="deadline")
    _execute(runner, context, dataset_root, attempt_id="deadline")

    assert observed == [90, 60, 30]


@pytest.mark.parametrize(
    "failure_point",
    ("before_worker_output", "after_output_before_state", "after_both_before_checkpoint"),
)
def test_partition_commit_failures_resume_from_exact_month(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_point: str,
) -> None:
    from research_pipeline.runtime import project_node_runner as project_node_runner_module

    runner, node = _runner(tmp_path)
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    failed = False

    if failure_point == "before_worker_output":
        original = project_node_runner_module.execute_project_worker_attempt

        def fail_before_worker_output(**kwargs):
            nonlocal failed
            if kwargs.get("partition_key") == "2023-02" and not failed:
                failed = True
                raise RuntimeIntegrityError("故障注入：Worker 输出前")
            return original(**kwargs)

        monkeypatch.setattr(
            project_node_runner_module,
            "execute_project_worker_attempt",
            fail_before_worker_output,
        )
    elif failure_point == "after_output_before_state":
        original = runner._commit_project_worker_state
        state_commit_count = 0

        def fail_before_state(external, state):
            nonlocal failed, state_commit_count
            state_commit_count += 1
            if state_commit_count == 2 and not failed:
                failed = True
                raise RuntimeIntegrityError("故障注入：月输出后、state 前")
            return original(external, state)

        monkeypatch.setattr(runner, "_commit_project_worker_state", fail_before_state)
    else:
        original = PartitionCheckpointStore.commit

        def fail_before_checkpoint(store, checkpoint):
            nonlocal failed
            if checkpoint.expectation.partition_key == "2023-02" and not failed:
                failed = True
                raise RuntimeIntegrityError("故障注入：输出和 state 后、checkpoint 前")
            return original(store, checkpoint)

        monkeypatch.setattr(PartitionCheckpointStore, "commit", fail_before_checkpoint)

    first_context = _context(tmp_path / "run", node, dataset, work_name="first")
    with pytest.raises(RuntimeIntegrityError, match="故障注入"):
        _execute(runner, first_context, dataset_root, attempt_id="first")
    assert failed is True

    checkpoints = (
        first_context.external_store.root.parent
        / "partition-checkpoints"
        / ("d" * 64)
    )
    assert (checkpoints / "2023-01.json").is_file()
    assert not (checkpoints / "2023-02.json").exists()

    resume_context = _context(tmp_path / "run", node, dataset, work_name="resume")
    _execute(runner, resume_context, dataset_root, attempt_id="resume")
    rerun_months = sorted(
        path.parent.parent.name
        for path in (resume_context.work_dir / "partitions").rglob("result.json")
    )
    assert rerun_months == ["2023-02", "2023-03"]
