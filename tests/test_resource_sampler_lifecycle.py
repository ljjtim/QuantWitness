"""运行资源采样、共享租约和失败释放。"""

from pathlib import Path

import pytest

from research_pipeline.runtime import (
    AuditEnvironmentManifest, CheckpointPolicy, DagSpec, EventStore, NodeSpec, PartitionSpec,
    ResourceBudget, RetryPolicy, RuntimeExecutionService, RuntimeNodeValue, RuntimeWorkerError,
)
from research_pipeline.runtime.resource_governor import ResourceUsageSampler, ResourceVector
from research_pipeline.runtime.resource_pool import (
    ResourceGovernor, ResourceGovernorConfig,
)
import research_pipeline.runtime.node_attempt_executor as execution_module
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest
from test_generic_lifecycle import _patched_runtime_adapters


def _run(root: Path, *, governor=None, local_process_slots=None, action=None):
    definition = build_mainline_operator_manifest().require_operator("data.catalog.admission", "1.0.0")
    node = NodeSpec(
        "admission", definition.implementation_ref.implementation_id, (),
        tuple((item.port, item.artifact_type) for item in definition.output_schema),
        ResourceBudget(3 * 1024**3, 1, 1024**2, 30), RetryPolicy(1, ()),
        CheckpointPolicy.REQUIRED, PartitionSpec(False),
    )
    dag = DagSpec("sampler-lifecycle", (node,), ())
    service = RuntimeExecutionService(
        audit_environment=AuditEnvironmentManifest.capture(
            build_artifact_digest="a" * 64, dependency_distribution_digests={"numpy": "b" * 64},
        ), numerical_backend_names=("numpy",), resource_governor=governor,
        resource_timeout_seconds=1 if governor else None,
        local_process_slots=local_process_slots,
    )
    if action is None:
        def action(context):
            return RuntimeNodeValue.inline(name="admission", artifact_type=node.output_types[0][1], content=b"admitted")
    with _patched_runtime_adapters(dag, action):
        return service.execute(dag=dag, environment=None, run_root=root,
                               project_id="sampler-fixture", root_seed=7,
                               fixed_clock="2026-09-07T00:00:00+08:00",
                               process_slots_by_node={"admission": local_process_slots} if local_process_slots else None)


def _governor(root):
    return ResourceGovernor(ResourceGovernorConfig(
        root, ResourceVector(3 * 1024**3, 2, 2 * 1024**2, 2),
        stale_after_seconds=5, poll_interval_seconds=0.01,
    ))


def test_direct_service_without_resource_capacity_does_not_start_sampler(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("未声明运行容量的测试服务创建了 sampler")
    monkeypatch.setattr(execution_module, "ResourceUsageSampler", forbidden)
    assert _run(tmp_path / "default")["status"] == "succeeded"


@pytest.mark.parametrize("actual", (6, 7))
def test_local_six_slot_budget_and_no_shared_state(tmp_path, monkeypatch, actual):
    from research_pipeline.runtime import EventStore
    from research_pipeline.application.research_run import _local_process_slots
    from types import SimpleNamespace

    class SimulatedProcesses(ResourceUsageSampler):
        def __enter__(self):
            super().__enter__()
            assert self.interval_seconds == 1
            self.max_processes = actual
            return self

        def __exit__(self, *args):
            super().__exit__(*args)
            assert not self._thread.is_alive()

    slots = _local_process_slots(SimpleNamespace())
    assert slots == 6
    monkeypatch.setattr(execution_module, "ResourceUsageSampler", SimulatedProcesses)
    root = tmp_path / "run"
    if actual > slots:
        with pytest.raises(RuntimeWorkerError) as caught:
            _run(root, local_process_slots=slots)
        assert caught.value.failure_payload["exceeded"]["process_slots"] == {
            "actual": actual, "limit": slots,
        }
        assert not any(event.kind == "checkpoint_committed" for event in EventStore(root).read_events())
    else:
        assert _run(root, local_process_slots=slots)["status"] == "succeeded"
        checkpoint, = [event for event in EventStore(root).read_events() if event.kind == "checkpoint_committed"]
        assert checkpoint.payload["resource_usage"]["max_processes"] == slots
    assert not tuple(root.rglob("resource-governor.json"))
    assert not tuple(root.rglob("resource-governor.lock"))


def test_governor_run_records_local_measurement(tmp_path, monkeypatch):
    governor = _governor(tmp_path / "governor")
    calls = []

    class ObservedSampler(ResourceUsageSampler):
        def __init__(self, *args, **kwargs):
            calls.append("construct")
            super().__init__(*args, **kwargs)

        def __enter__(self):
            calls.append("enter")
            return super().__enter__()

        def __exit__(self, *args):
            super().__exit__(*args)
            assert not self._thread.is_alive()
            calls.append("exit")

    monkeypatch.setattr(execution_module, "ResourceUsageSampler", ObservedSampler)
    root = tmp_path / "run"
    assert _run(root, governor=governor)["status"] == "succeeded"
    assert calls == ["construct", "enter", "exit"]
    checkpoint, = [event for event in EventStore(root).read_events() if event.kind == "checkpoint_committed"]
    assert checkpoint.payload["resource_usage"]["peak_rss_bytes"] > 0
    assert not any(lease["status"] == "active" for lease in governor.snapshot()["leases"])


def test_worker_timeout_keeps_failure_cleanup(tmp_path, monkeypatch):
    governor = _governor(tmp_path / "governor")
    exited = []

    class ClosingSampler(ResourceUsageSampler):
        def __exit__(self, *args):
            super().__exit__(*args)
            exited.append(not self._thread.is_alive())

    monkeypatch.setattr(execution_module, "ResourceUsageSampler", ClosingSampler)

    def action(_context):
        raise TimeoutError("worker 超时")

    root = tmp_path / "run"
    with pytest.raises(RuntimeWorkerError):
        _run(root, governor=governor, action=action)
    assert exited == [True]
    assert not any(event.kind == "checkpoint_committed" for event in EventStore(root).read_events())
    assert not any(lease["status"] == "active" for lease in governor.snapshot()["leases"])


def test_sampler_counts_simultaneous_work_and_current_checkpoint_only(tmp_path):
    work = tmp_path / "work" / "attempt-1"
    stage = tmp_path / "staging" / "attempt-1"
    history = tmp_path / "staging" / "attempt-old"
    for directory in (work, stage, history):
        directory.mkdir(parents=True)
    (work / "value").write_bytes(b"w" * 90)
    (stage / "value").write_bytes(b"s" * 20)
    (history / "value").write_bytes(b"h" * 1000)
    sampler = ResourceUsageSampler(work, additional_scratch_roots=(stage,))
    sampler._sample()
    assert sampler.peak_scratch_bytes == 110
    (work / "value").unlink()
    (stage / "value").write_bytes(b"s" * 100)
    sampler._sample()
    assert sampler.peak_scratch_bytes == 110


@pytest.mark.parametrize("shared", (False, True))
def test_checkpoint_staging_excess_rejects_publication(tmp_path, shared):
    def action(context):
        # 工作目录本身恰好落在额度内；完整 checkpoint 会使同时占用超额。
        (context.work_dir / "scratch.bin").write_bytes(b"x" * (1024 ** 2))
        return RuntimeNodeValue.inline(name="admission", artifact_type=context.node.output_types[0][1], content=b"admitted")
    root = tmp_path / "run"
    with pytest.raises(RuntimeWorkerError) as caught:
        _run(root, governor=_governor(tmp_path / "governor") if shared else None,
             local_process_slots=None if shared else 6, action=action)
    assert caught.value.error_code == "resource_exceeded"
    scratch = caught.value.failure_payload["exceeded"]["temp_bytes"]
    assert scratch["limit"] == 1024 ** 2
    assert scratch["actual"] > scratch["limit"]
    assert not list((root / "checkpoints").iterdir())
