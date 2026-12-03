"""主 DAG 真实 spawn：计算重叠、父提交、预算与恢复。"""
from __future__ import annotations

from dataclasses import replace
import json
import os
from pathlib import Path
import time
from types import SimpleNamespace

import psutil
import pytest

from research_pipeline.runtime import (
    AuditEnvironmentManifest, CheckpointPolicy, DagSpec, Edge, EventStore,
    ExecutionMode, NodeSpec, PartitionSpec, ResourceBudget, ResourceCapacity,
    RetryPolicy, RuntimeAdmissionError, RuntimeExecutionService, RuntimeNodeOutputs,
    RuntimeNodeValue, RuntimeWorkerError,
)
from research_pipeline.runtime import execution_service as service_module
from research_pipeline.runtime import node_attempt_executor, operator_definition_factory
from research_pipeline.runtime import dag_parallel


pytestmark = pytest.mark.integration

MIB = 1024**2


def _spawn_adapter(context):
    # 子进程也安装禁库拦截；本夹具只操作文件与 typed inline/external 工件。
    import sqlite3
    import duckdb
    def forbidden(*args, **kwargs):
        raise AssertionError("测试禁止数据库")
    sqlite3.connect = forbidden
    duckdb.connect = forbidden
    settings = context.environment.get(context.node.node_id, {})
    trace = context.work_dir / "trace.json"
    started = time.monotonic()
    trace.write_text(json.dumps({"pid": os.getpid(), "start": started,
                                "parallel_workers": context.node_context.parallel_workers}), encoding="utf-8")
    for value in context.inputs.values():
        if value.external_commit is not None:
            context.external_store.verify(value.external_commit.semantic_hash)
    if settings.get("dataset"):
        from research_pipeline.data_plane import ArtifactResolver
        from research_pipeline.data_plane import snapshots
        def no_child_hash(*args, **kwargs):
            raise AssertionError("child 不得执行完整内容摘要")
        snapshots._sha256 = no_child_hash
        descriptor = settings["dataset"]
        for _ in range(2):
            dataset = ArtifactResolver(descriptor["root"]).resolve(descriptor["reference"])
            assert sum(batch.num_rows for batch in dataset.iter_batches(
                columns=("event",), batch_size=1)) == 2
    if settings.get("start_barrier"):
        barrier = Path(settings["start_barrier"])
        (barrier / context.node.node_id).write_text("ready", encoding="utf-8")
        deadline = time.monotonic() + 10
        while not all((barrier / name).is_file() for name in ("a", "b")):
            if time.monotonic() >= deadline:
                raise AssertionError("两个并行 Worker 未同时到达同步点")
            time.sleep(0.01)
    time.sleep(settings.get("sleep", 0.3))
    if settings.get("fail"):
        raise RuntimeWorkerError("夹具失败", error_code=settings.get("code", "operator_execution_failed"))
    if settings.get("scratch"):
        (context.work_dir / "payload.bin").write_bytes(b"x" * settings["scratch"])
    content = context.node.node_id.encode()
    if settings.get("external"):
        staging = context.external_store.prepare()
        (staging / "payload.bin").write_bytes(content * settings.get("external_repeat", 1))
        value = RuntimeNodeValue.external(context.external_store.commit(
            staging, artifact_name="out", artifact_type="fixture.value"))
    else:
        value = RuntimeNodeValue.inline(name="out", artifact_type="fixture.value", content=content)
    trace.write_text(json.dumps({"pid": os.getpid(), "start": started, "end": time.monotonic(),
                                "parallel_workers": context.node_context.parallel_workers}), encoding="utf-8")
    if settings.get("exit_after_result"):
        from multiprocessing.util import Finalize
        # spawn target 已发送结果后，进程退出阶段仍可能失败。
        Finalize(None, os._exit, args=(17,), exitpriority=0)
    return RuntimeNodeOutputs.single(value)


def _node(name, *, pure=True, implementation="fixture.spawn", cpu=1, memory=512*MIB, temp=8*MIB, wall=30):
    return NodeSpec(name, implementation, (), (("out", "fixture.value"),),
                    ResourceBudget(memory, cpu, temp, wall),
                    RetryPolicy(3, ("operator_execution_failed", "worker_process_failed", "heartbeat_timeout")),
                    CheckpointPolicy.REQUIRED, PartitionSpec(False), pure=pure,
                    configuration_hash="f"*64)


def _service(monkeypatch, nodes, *, capacity=None, governor=None):
    definitions = tuple(SimpleNamespace(
        implementation_ref=SimpleNamespace(implementation_id=implementation, code_hash="a"*64),
        runtime_adapter_ref=SimpleNamespace(adapter_id=implementation, code_hash="b"*64,
                                            module_name=__name__, symbol_name="_spawn_adapter"),
        definition_hash="c"*64, cache_compatibility_mode="byte_exact",
        name="fixture.spawn", version="1.0.0", resource_hint_ref="fixture.profile",
        payload=lambda implementation=implementation: {
            "operator_spec": {"code_hash": "a"*64, "spec_hash": "c"*64},
            "implementation_ref": {"code_hash": "a"*64, "implementation_id": implementation},
            "runtime_adapter_ref": {"code_hash": "b"*64, "adapter_id": implementation},
        },
    ) for implementation in sorted({node.implementation_id for node in nodes}))
    monkeypatch.setattr(service_module, "build_mainline_operator_manifest", lambda: SimpleNamespace(definitions=definitions))
    monkeypatch.setattr(node_attempt_executor, "production_runtime_adapter_code_hash", lambda _: "b"*64)
    monkeypatch.setattr(operator_definition_factory, "semantic_implementation_code_hash", lambda _: "d"*64)
    audit = AuditEnvironmentManifest.capture(build_artifact_digest="a"*64,
                                              dependency_distribution_digests={"runtime": "b"*64})
    return RuntimeExecutionService(audit_environment=audit, numerical_backend_names=(),
                                   resource_capacity=capacity or ResourceCapacity(4*1024*MIB, 4, 64*MIB, 4),
                                   resource_governor=governor,
                                   resource_timeout_seconds=2 if governor else None)


def _run(service, root, nodes, *, edges=(), environment=None, mode=ExecutionMode.BOUNDED_PARALLEL,
         workers=2, slots=None, **kwargs):
    return service.execute(dag=DagSpec("spawn_fixture", tuple(nodes), tuple(edges)),
                           environment=environment or {}, run_root=root, project_id="fixture",
                           root_seed=7, fixed_clock="2026-10-18T00:00:00+00:00", mode=mode,
                           workers=workers, process_slots_by_node=slots, **kwargs)


def _trace(root, node, attempt=1):
    return json.loads((root / "work" / f"{node}-attempt-{attempt}" / "trace.json").read_text(encoding="utf-8"))


def _overlap(a, b):
    return max(a["start"], b["start"]) < min(a["end"], b["end"])


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import duckdb
    import sqlite3
    def forbidden(*args, **kwargs):
        raise AssertionError("测试禁止数据库")
    monkeypatch.setattr(duckdb, "connect", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)


@pytest.mark.parametrize("mode", [ExecutionMode.BOUNDED_PARALLEL, ExecutionMode.PARTITIONED_BATCH])
def test_real_spawn_overlap_parent_writer_and_resume(tmp_path, monkeypatch, mode):
    nodes = (_node("a"), _node("b"), replace(_node("c"), input_types=(("in", "fixture.value"),)))
    edges = (Edge("a", "out", "c", "in", "fixture.value"),)
    service = _service(monkeypatch, nodes)
    writers = []
    original = EventStore.append
    def append(store, *args, **kwargs):
        writers.append(os.getpid())
        return original(store, *args, **kwargs)
    monkeypatch.setattr(EventStore, "append", append)
    result = _run(service, tmp_path, nodes, edges=edges, mode=mode,
                  environment={"a": {"sleep": 0.6, "external": True}, "b": {"sleep": 0.6}})
    assert result["status"] == "succeeded"
    a, b = _trace(tmp_path, "a"), _trace(tmp_path, "b")
    assert a["pid"] != b["pid"] != os.getpid()
    assert _overlap(a, b)
    assert set(writers) == {os.getpid()}
    assert not psutil.pid_exists(a["pid"]) and not psutil.pid_exists(b["pid"])
    resumed = _run(service, tmp_path, nodes, edges=edges, mode=mode, resume=True)
    assert resumed["reused_nodes"] == ["a", "b", "c"]
    assert resumed["outputs"] == result["outputs"]


@pytest.mark.parametrize("reason", ["cpu", "memory", "temp", "workers", "pure", "selection"])
def test_budget_and_exclusive_nodes_do_not_overlap(tmp_path, monkeypatch, reason):
    nodes = [_node("a"), _node("b")]
    capacity = ResourceCapacity(4*1024*MIB, 4, 64*MIB, 4)
    workers = 2
    if reason == "cpu":
        capacity = replace(capacity, cpu_slots=1)
    elif reason == "memory":
        capacity = replace(capacity, memory_bytes=dag_parallel.supervisor_memory_reserve()+800*MIB)
    elif reason == "temp":
        capacity = replace(capacity, temp_bytes=8*MIB)
    elif reason == "workers":
        workers = 1
    elif reason == "pure":
        nodes[0] = replace(nodes[0], pure=False)
    else:
        nodes[0] = replace(nodes[0], implementation_id="research.model.selection.v2")
    service = _service(monkeypatch, nodes, capacity=capacity)
    _run(service, tmp_path, nodes, workers=workers)
    assert not _overlap(_trace(tmp_path, "a"), _trace(tmp_path, "b"))


def test_failure_drains_success_stops_submission_and_retry_reuses(tmp_path, monkeypatch):
    nodes = (_node("a"), _node("b"), _node("c"))
    service = _service(monkeypatch, nodes)
    with pytest.raises(RuntimeWorkerError):
        _run(service, tmp_path, nodes, environment={"a": {"fail": True, "sleep": 0.1}, "b": {"sleep": 0.7}})
    projection = EventStore(tmp_path).replay()
    assert projection.run_status == "paused"
    assert projection.node_statuses["b"] == "succeeded"
    assert "c" not in projection.node_statuses
    result = _run(service, tmp_path, nodes, resume=True, retry_node_id="a")
    assert result["status"] == "succeeded"
    assert "b" in result["reused_nodes"]


def test_two_failures_aggregate_run_status_once(tmp_path, monkeypatch):
    nodes = (_node("a"), _node("b"))
    service = _service(monkeypatch, nodes)
    with pytest.raises(RuntimeWorkerError):
        _run(service, tmp_path, nodes, environment={"a": {"fail": True}, "b": {"fail": True, "code": "resource_exceeded"}})
    events = EventStore(tmp_path).read_events()
    assert [event.payload["status"] for event in events if event.kind == "run_status_changed"] == ["created", "planned", "running", "failed"]


def test_driver_interrupt_reaps_children_and_allows_recovery(tmp_path, monkeypatch):
    nodes = (_node("a"), _node("b"))
    service = _service(monkeypatch, nodes)
    original = dag_parallel.time.sleep
    def interrupt(seconds):
        if seconds == 0.01:
            raise KeyboardInterrupt()
        original(seconds)
    children_before = {process.pid for process in psutil.Process().children(recursive=True)}
    with monkeypatch.context() as patch:
        patch.setattr(dag_parallel.time, "sleep", interrupt)
        with pytest.raises(KeyboardInterrupt):
            _run(service, tmp_path, nodes, environment={"a": {"sleep": 10}, "b": {"sleep": 10}})
    assert not [process for process in psutil.Process().children(recursive=True) if process.pid not in children_before]
    assert not (tmp_path / ".writer.lock").exists()
    assert EventStore(tmp_path).replay().run_status == "paused"


def test_scratch_exceeded_does_not_publish_checkpoint(tmp_path, monkeypatch):
    nodes = (_node("a", temp=1024),)
    service = _service(monkeypatch, nodes)
    with pytest.raises(RuntimeWorkerError):
        _run(service, tmp_path, nodes, environment={"a": {"scratch": 4096}})
    assert not list((tmp_path / "checkpoints").glob("*/COMMITTED"))


def test_invalid_environment_rejected_before_owner(tmp_path, monkeypatch):
    nodes = (_node("a"),)
    service = _service(monkeypatch, nodes)
    root = tmp_path / "never-created"
    with pytest.raises(RuntimeAdmissionError, match="序列化"):
        _run(service, root, nodes, environment={"callback": lambda: None})
    assert not root.exists()


def test_node_parallel_allowance_and_process_total(tmp_path, monkeypatch):
    nodes = (_node("a", cpu=2),)
    service = _service(monkeypatch, nodes)
    _run(service, tmp_path, nodes, workers=3, slots={"a": 6})
    assert _trace(tmp_path, "a")["parallel_workers"] == 2


@pytest.mark.parametrize("limited", [False, True])
def test_governor_nested_leases_process_limits_and_sample_scope(tmp_path, monkeypatch, limited):
    from research_pipeline.runtime.resource_governor import ResourceVector
    from research_pipeline.runtime.resource_pool import ResourceGovernor, ResourceGovernorConfig
    nodes = (_node("a"), _node("b"))
    base = dag_parallel.spawn_base_process_slots()
    slots = dag_parallel.supervisor_process_slots() + base * (1 if limited else 2)
    governor = ResourceGovernor(ResourceGovernorConfig(tmp_path / "pool",
        ResourceVector(4*1024*MIB, 4, 64*MIB, slots), poll_interval_seconds=0.01))
    service = _service(monkeypatch, nodes, governor=governor)
    settings = {"external": True}
    if not limited:
        # 同步启动消除机器负载对短休眠重叠判断的影响。
        barrier = tmp_path / "start-barrier"
        barrier.mkdir()
        settings["start_barrier"] = str(barrier)
    _run(service, tmp_path / "run", nodes, environment={"a": settings, "b": settings})
    assert _overlap(_trace(tmp_path / "run", "a"), _trace(tmp_path / "run", "b")) == (not limited)
    leases = governor.snapshot()["leases"]
    roots = [lease for lease in leases if lease["parent_lease_id"] is None]
    assert len(roots) == 1
    assert roots[0]["vector"]["process_slots"] == slots
    assert all(lease["status"] != "active" for lease in leases)
    committed = [
        event for event in EventStore(tmp_path / "run").read_events()
        if event.kind == "checkpoint_committed"
    ]
    assert len(committed) == 2
    assert all(event.payload["resource_usage"]["max_processes"] <= base for event in committed)


def test_spawn_inputs_verified_once_by_supervisor(tmp_path, monkeypatch):
    from test_snapshot_layout import layout_table, layout_plan, publish
    from research_pipeline.data_plane import build_dataset_artifact_ref, snapshots
    table = layout_table(2, months=1)
    snapshot = publish(tmp_path / "source", table, layout_plan(table), 1)
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path)
    original = snapshots._sha256
    calls = []
    def counted(path):
        calls.append((os.getpid(), path))
        return original(path)
    monkeypatch.setattr(snapshots, "_sha256", counted)
    nodes = (_node("a"), _node("b"))
    service = _service(monkeypatch, nodes)
    descriptor = {"root": tmp_path, "reference": reference}
    _run(service, tmp_path / "run", nodes,
         environment={"a": {"dataset": descriptor}, "b": {"dataset": descriptor}})
    assert len(calls) == len(reference.partitions)
    assert all(pid == os.getpid() for pid, _ in calls)


def test_spawn_start_failure_reaps_child(tmp_path, monkeypatch):
    nodes = (_node("a"),)
    service = _service(monkeypatch, nodes)
    before = {process.pid for process in psutil.Process().children(recursive=True)}
    def fail_bind(self, pid):
        raise OSError("采样握手失败")
    monkeypatch.setattr(dag_parallel.DagUsageSampler, "bind", fail_bind)
    with pytest.raises(RuntimeWorkerError):
        _run(service, tmp_path, nodes)
    assert not [process for process in psutil.Process().children(recursive=True) if process.pid not in before]
    assert EventStore(tmp_path).replay().run_status == "paused"


def test_serial_and_parallel_have_identical_typed_outputs(tmp_path, monkeypatch):
    nodes = (_node("a"), _node("b"))
    service = _service(monkeypatch, nodes)
    environment = {"a": {"external": True}, "b": {"external": True}}
    serial = _run(service, tmp_path / "serial", nodes, environment=environment,
                  mode=ExecutionMode.DETERMINISTIC_SERIAL, workers=1)
    parallel = _run(service, tmp_path / "parallel", nodes, environment=environment)
    assert serial["outputs"] == parallel["outputs"]


@pytest.mark.parametrize("mode", [ExecutionMode.BOUNDED_PARALLEL, ExecutionMode.PARTITIONED_BATCH])
def test_dynamic_refill_and_batch_barrier(tmp_path, monkeypatch, mode):
    nodes = (_node("a"), _node("b"), replace(_node("c"), input_types=(("in", "fixture.value"),)))
    edges = (Edge("a", "out", "c", "in", "fixture.value"),)
    service = _service(monkeypatch, nodes)
    _run(service, tmp_path, nodes, edges=edges, mode=mode,
         environment={"a": {"sleep": 0.1}, "b": {"sleep": 3}, "c": {"sleep": 0.3}})
    b, c = _trace(tmp_path, "b"), _trace(tmp_path, "c")
    if mode == ExecutionMode.BOUNDED_PARALLEL:
        assert _overlap(b, c)
    else:
        assert c["start"] >= b["end"]


def test_external_staging_exceeded_does_not_publish_checkpoint(tmp_path, monkeypatch):
    nodes = (_node("a", temp=1024),)
    service = _service(monkeypatch, nodes)
    with pytest.raises(RuntimeWorkerError) as failure:
        _run(service, tmp_path, nodes, environment={"a": {"external": True, "external_repeat": 4096}})
    assert failure.value.error_code == "resource_exceeded"
    assert not list((tmp_path / "checkpoints").glob("*/COMMITTED"))
    assert not list((tmp_path / "external-artifacts" / "objects").glob("*/COMMITTED"))


def test_success_message_followed_by_nonzero_exit_rejects_checkpoint(tmp_path, monkeypatch):
    nodes = (_node("a"),)
    service = _service(monkeypatch, nodes)
    with pytest.raises(RuntimeWorkerError) as failure:
        _run(service, tmp_path, nodes, environment={"a": {"exit_after_result": True}})
    assert failure.value.error_code == "worker_process_failed"
    assert failure.value.failure_payload == {"exit_code": 17, "result_received": True}
    events = EventStore(tmp_path).read_events()
    assert any(event.kind == "diagnostic" and event.payload["error_code"] == "worker_process_failed"
               for event in events)
    assert not any(event.kind == "checkpoint_committed" for event in events)
    assert not list((tmp_path / "checkpoints").glob("*/COMMITTED"))
    assert EventStore(tmp_path).replay().node_statuses["a"] == "retryable_failed"
    assert not psutil.pid_exists(_trace(tmp_path, "a")["pid"])
    assert not (tmp_path / ".writer.lock").exists()
