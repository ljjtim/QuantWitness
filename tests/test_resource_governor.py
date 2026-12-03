from __future__ import annotations

from dataclasses import asdict
import json
import multiprocessing
from pathlib import Path
import time
from types import SimpleNamespace

import psutil
import pytest

from research_pipeline.extensions import RegisteredOperatorBinding, TrustedOperatorRegistry
from research_pipeline.platform.operator_contracts import (
    OperatorGraphRecipe,
    OperatorNodeRecipe,
    OperatorSpec,
    PortSpec,
)
from research_pipeline.runtime.errors import RuntimeAdmissionError, RuntimeIntegrityError
from research_pipeline.runtime import (
    AuditEnvironmentManifest,
    CheckpointPolicy,
    DagSpec,
    EventStore,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeExecutionService,
    RuntimeNodeValue,
    RuntimeWorkerError,
)
from research_pipeline.runtime.resource_governor import ResourceUsageSampler, ResourceVector
from research_pipeline.runtime.resource_pool import (
    ResourceGovernor, ResourceGovernorConfig, ResourceLease, read_resource_governor_state,
)
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest
from research_pipeline.runtime.operator_registry import (
    build_mainline_operator_registry,
    operator_process_slots_by_node,
)
from test_generic_lifecycle import _patched_runtime_adapters


ROOT = Path(__file__).resolve().parents[1]
TEST_ENVIRONMENT_HASH = "e" * 64


def _config(path: str | Path, *, stale: float = 5.0) -> ResourceGovernorConfig:
    return ResourceGovernorConfig(
        Path(path),
        ResourceVector(100, 4, 100, 4),
        stale_after_seconds=stale,
        poll_interval_seconds=0.01,
    )


def _acquire_once(state_dir: str, owner: str, output, stale: float = 5.0) -> None:
    governor = ResourceGovernor(_config(state_dir, stale=stale))
    lease = governor.acquire(
        owner_id=owner,
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=30,
    )
    output.put((owner, lease.sequence, asdict(lease)))
    time.sleep(0.1)
    governor.release(lease)


def _acquire_and_wait(state_dir: str, output) -> None:
    governor = ResourceGovernor(_config(state_dir, stale=30))
    lease = governor.acquire(
        owner_id="被强杀进程",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=5,
    )
    output.put(asdict(lease))
    time.sleep(30)


def _wait_in_queue(state_dir: str) -> None:
    governor = ResourceGovernor(_config(state_dir, stale=30))
    governor.acquire(
        owner_id="queued-process",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=30,
    )


def _acquire_partial_until_released(state_dir: str, owner: str, output, release) -> None:
    governor = ResourceGovernor(_config(state_dir, stale=30))
    lease = governor.acquire(
        owner_id=owner,
        vector=ResourceVector(40, 1, 40, 1),
        timeout_seconds=30,
    )
    output.put((owner, lease.sequence))
    release.wait(timeout=30)
    governor.release(lease)


def _wait_for_requests(governor: ResourceGovernor, count: int) -> None:
    # Windows spawn 需要重新导入测试模块；机器繁忙时可能超过 5 秒，
    # 不能让第一个真实 FIFO 请求在第二个进程登记前自行超时。
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if len(governor.snapshot()["requests"]) == count:
            return
        time.sleep(0.01)
    raise AssertionError(f"等待 {count} 个资源申请超时")


def test_resource_governor_read_projection_has_no_write_side_effect(
    tmp_path: Path,
) -> None:
    config = _config(tmp_path / "governor")
    governor = ResourceGovernor(config)
    lease = governor.acquire(
        owner_id="project/run/node/attempt",
        vector=ResourceVector(40, 1, 40, 1),
        timeout_seconds=1,
    )
    state_path = config.state_dir / "resource-governor.json"
    before = state_path.read_bytes()
    projection = read_resource_governor_state(config)
    after = state_path.read_bytes()

    assert before == after
    assert projection is not None
    assert projection["leases"][0]["lease_id"] == lease.lease_id
    governor.release(lease)


def test_cross_process_fifo_and_no_oversell(tmp_path: Path) -> None:
    stale_seconds = 60.0
    governor = ResourceGovernor(
        _config(tmp_path / "governor", stale=stale_seconds)
    )
    blocker = governor.acquire(
        owner_id="blocker",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=1,
    )
    context = multiprocessing.get_context("spawn")
    output = context.Queue()
    first = context.Process(
        target=_acquire_once,
        args=(str(governor.config.state_dir), "first", output, stale_seconds),
    )
    second = context.Process(
        target=_acquire_once,
        args=(str(governor.config.state_dir), "second", output, stale_seconds),
    )
    first.start()
    _wait_for_requests(governor, 1)
    second.start()
    _wait_for_requests(governor, 2)
    governor.release(blocker)
    acquired = [output.get(timeout=10), output.get(timeout=10)]
    first.join(timeout=10)
    second.join(timeout=10)
    assert first.exitcode == second.exitcode == 0
    assert [item[0] for item in acquired] == ["first", "second"]
    assert acquired[0][1] < acquired[1][1]
    assert not [item for item in governor.snapshot()["leases"] if item["status"] == "active"]


def test_independent_processes_hold_compatible_leases_at_the_same_time(
    tmp_path: Path,
) -> None:
    governor = ResourceGovernor(_config(tmp_path / "governor", stale=30))
    context = multiprocessing.get_context("spawn")
    output = context.Queue()
    release = context.Event()
    processes = tuple(
        context.Process(
            target=_acquire_partial_until_released,
            args=(str(governor.config.state_dir), owner, output, release),
        )
        for owner in ("first", "second")
    )
    for process in processes:
        process.start()
    acquired = {output.get(timeout=30)[0] for _ in processes}
    active = [
        item
        for item in governor.snapshot()["leases"]
        if item["status"] == "active"
    ]
    release.set()
    for process in processes:
        process.join(timeout=30)

    assert acquired == {"first", "second"}
    assert len(active) == 2
    assert all(item["vector"] == ResourceVector(40, 1, 40, 1).to_dict() for item in active)
    assert all(process.exitcode == 0 for process in processes)


def test_timeout_is_explicit_and_does_not_change_request(tmp_path: Path) -> None:
    governor = ResourceGovernor(_config(tmp_path / "governor"))
    lease = governor.acquire(
        owner_id="first",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=1,
    )
    with pytest.raises(RuntimeAdmissionError, match="FIFO 序号"):
        governor.acquire(
            owner_id="timeout",
            vector=ResourceVector(1, 1, 1, 1),
            timeout_seconds=0.05,
        )
    assert governor.snapshot()["requests"] == []
    governor.release(lease)


def test_process_slot_derivation_is_independent_of_node_identity() -> None:
    registry = build_mainline_operator_registry()
    definition = build_mainline_operator_manifest().require_operator(
        "data.catalog.admission",
        "1.0.0",
    )

    def node(node_id: str) -> NodeSpec:
        return NodeSpec(
            node_id,
            definition.implementation_ref.implementation_id,
            (),
            tuple(
                (item.port, item.artifact_type)
                for item in definition.output_schema
            ),
            ResourceBudget(1024, 1, 1024, 30),
            RetryPolicy(1, ()),
            CheckpointPolicy.REQUIRED,
            PartitionSpec(False),
            configuration_hash="f" * 64,
        )

    first = operator_process_slots_by_node(
        DagSpec("first", (node("alpha"),), ()),
        OperatorGraphRecipe.build(
            graph_id="first",
            nodes=(
                OperatorNodeRecipe(
                    "alpha", "data.catalog.admission", "1.0.0", (), {}, ()
                ),
            ),
        ),
        registry,
    )
    second = operator_process_slots_by_node(
        DagSpec("second", (node("renamed"),), ()),
        OperatorGraphRecipe.build(
            graph_id="second",
            nodes=(
                OperatorNodeRecipe(
                    "renamed", "data.catalog.admission", "1.0.0", (), {}, ()
                ),
            ),
        ),
        registry,
    )

    assert first == {"alpha": 1}
    assert second == {"renamed": 1}


def test_shared_runtime_bridge_uses_each_operator_process_slot_declaration() -> None:
    def specification(operator_id: str, slots: int, code_hash: str) -> OperatorSpec:
        return OperatorSpec.build(
            operator_id=operator_id,
            operator_version="1.0.0",
            input_ports=(),
            output_ports=(PortSpec("result", "research.statistics.v1"),),
            parameters=(),
            strategy_roles=(),
            resource_profile={
                "memory_bytes": 1024,
                "cpu_slots": 1,
                "temp_bytes": 1024,
                "process_slots": slots,
                "wall_seconds": 30,
            },
            determinism_mode="deterministic",
            seed_policy="none",
            code_hash=code_hash,
            pit_capabilities=("pit.as_of.v1",),
        )

    first_spec = specification("research.fixture.first", 2, "a" * 64)
    second_spec = specification("research.fixture.second", 3, "b" * 64)
    implementation_id = "project.fixture.worker.v1"
    registry = TrustedOperatorRegistry(
        operators=(first_spec, second_spec),
        strategies=(),
        bindings=(
            RegisteredOperatorBinding(
                first_spec.operator_id,
                first_spec.operator_version,
                first_spec.code_hash,
                object(),
                implementation_id,
            ),
            RegisteredOperatorBinding(
                second_spec.operator_id,
                second_spec.operator_version,
                second_spec.code_hash,
                object(),
                implementation_id,
            ),
        ),
    )

    def runtime_node(node_id: str) -> NodeSpec:
        return NodeSpec(
            node_id,
            implementation_id,
            (),
            (("result", "research.statistics.v1"),),
            ResourceBudget(1024, 1, 1024, 30),
            RetryPolicy(1, ()),
            CheckpointPolicy.REQUIRED,
            PartitionSpec(False),
            configuration_hash="f" * 64,
        )

    dag = DagSpec(
        "shared_bridge",
        (runtime_node("first"), runtime_node("second")),
        (),
    )
    recipe = OperatorGraphRecipe.build(
        graph_id="shared_bridge",
        nodes=(
            OperatorNodeRecipe(
                "first", first_spec.operator_id, "1.0.0", (), {}, ()
            ),
            OperatorNodeRecipe(
                "second", second_spec.operator_id, "1.0.0", (), {}, ()
            ),
        ),
    )

    assert operator_process_slots_by_node(dag, recipe, registry) == {
        "first": 2,
        "second": 3,
    }


def test_governor_identity_covers_every_shared_decision_parameter(tmp_path: Path) -> None:
    state_dir = tmp_path / "governor"
    baseline = _config(state_dir)
    variants = (
        ResourceGovernorConfig(state_dir, ResourceVector(101, 4, 100, 4), 5.0, 0.01),
        ResourceGovernorConfig(state_dir, ResourceVector(100, 5, 100, 4), 5.0, 0.01),
        ResourceGovernorConfig(state_dir, ResourceVector(100, 4, 101, 4), 5.0, 0.01),
        ResourceGovernorConfig(state_dir, ResourceVector(100, 4, 100, 5), 5.0, 0.01),
        ResourceGovernorConfig(state_dir, baseline.capacity, 6.0, 0.01),
        ResourceGovernorConfig(state_dir, baseline.capacity, 5.0, 0.02),
    )
    equivalent = ResourceGovernorConfig(state_dir, baseline.capacity, 5, 0.01)
    assert _config(state_dir).identity_hash == baseline.identity_hash == equivalent.identity_hash
    assert len({baseline.identity_hash, *(item.identity_hash for item in variants)}) == 7


@pytest.mark.parametrize(
    "changed",
    (
        lambda path: ResourceGovernorConfig(path, ResourceVector(101, 4, 100, 4), 5.0, 0.01),
        lambda path: ResourceGovernorConfig(path, ResourceVector(100, 4, 100, 4), 6.0, 0.01),
        lambda path: ResourceGovernorConfig(path, ResourceVector(100, 4, 100, 4), 5.0, 0.02),
    ),
)
def test_shared_state_rejects_a_different_governor_identity(tmp_path: Path, changed) -> None:
    state_dir = tmp_path / "governor"
    ResourceGovernor(_config(state_dir))
    with pytest.raises(RuntimeIntegrityError, match="配置身份"):
        ResourceGovernor(changed(state_dir))


def test_parent_child_conservation_and_idempotent_release(tmp_path: Path) -> None:
    governor = ResourceGovernor(_config(tmp_path / "governor"))
    parent = governor.acquire(
        owner_id="run/node/attempt",
        vector=ResourceVector(80, 2, 80, 3),
        timeout_seconds=1,
    )
    first = governor.acquire(
        owner_id="worker-1",
        vector=ResourceVector(40, 1, 40, 1),
        parent_lease_id=parent.lease_id,
        timeout_seconds=1,
    )
    second = governor.acquire(
        owner_id="worker-2",
        vector=ResourceVector(40, 1, 40, 1),
        parent_lease_id=parent.lease_id,
        timeout_seconds=1,
    )
    with pytest.raises(RuntimeAdmissionError, match="超时"):
        governor.acquire(
            owner_id="worker-3",
            vector=ResourceVector(1, 1, 1, 1),
            parent_lease_id=parent.lease_id,
            timeout_seconds=0.03,
        )
    assert governor.release(parent)
    assert not governor.release(parent)
    assert not governor.release(first)
    assert not governor.release(second)


def test_killed_process_is_reaped_without_waiting_for_pid_reuse(tmp_path: Path) -> None:
    governor = ResourceGovernor(_config(tmp_path / "governor", stale=30))
    context = multiprocessing.get_context("spawn")
    output = context.Queue()
    process = context.Process(target=_acquire_and_wait, args=(str(governor.config.state_dir), output))
    process.start()
    raw = output.get(timeout=10)
    lease = ResourceLease(
        raw["lease_id"], raw["request_id"], raw["owner_id"],
        ResourceVector(**raw["vector"]), raw["parent_lease_id"], raw["pid"],
        raw["process_started_at"], raw["sequence"],
    )
    process.kill()
    process.join(timeout=10)
    assert lease.lease_id in governor.reap_stale()
    replacement = governor.acquire(
        owner_id="replacement",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=1,
    )
    governor.release(replacement)


def test_killed_fifo_request_does_not_block_following_process(tmp_path: Path) -> None:
    governor = ResourceGovernor(_config(tmp_path / "governor", stale=30))
    blocker = governor.acquire(
        owner_id="blocker",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=1,
    )
    context = multiprocessing.get_context("spawn")
    process = context.Process(target=_wait_in_queue, args=(str(governor.config.state_dir),))
    process.start()
    _wait_for_requests(governor, 1)
    process.kill()
    process.join(timeout=10)
    governor.reap_stale()
    assert governor.snapshot()["requests"] == []
    governor.release(blocker)
    replacement = governor.acquire(
        owner_id="replacement",
        vector=ResourceVector(100, 4, 100, 4),
        timeout_seconds=1,
    )
    governor.release(replacement)


def test_state_corruption_fails_closed(tmp_path: Path) -> None:
    state_dir = tmp_path / "governor"
    ResourceGovernor(_config(state_dir))
    state_path = state_dir / "resource-governor.json"
    payload = json.loads(state_path.read_text(encoding="utf-8"))
    payload["capacity"]["memory_bytes"] = 101
    state_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="容量"):
        ResourceGovernor(_config(state_dir))


def test_governor_config_identity_tampering_fails_closed(tmp_path: Path) -> None:
    state_dir = tmp_path / "governor"
    ResourceGovernor(_config(state_dir))
    state_path = state_dir / "resource-governor.json"
    payload = json.loads(state_path.read_text(encoding="utf-8"))
    payload["governor_config_payload"]["poll_interval_seconds"] = 0.02
    state_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="配置身份"):
        ResourceGovernor(_config(state_dir))


def test_corrupted_child_total_fails_closed(tmp_path: Path) -> None:
    state_dir = tmp_path / "governor"
    governor = ResourceGovernor(_config(state_dir))
    parent = governor.acquire(
        owner_id="parent",
        vector=ResourceVector(80, 2, 80, 3),
        timeout_seconds=1,
    )
    governor.acquire(
        owner_id="child",
        vector=ResourceVector(40, 1, 40, 1),
        parent_lease_id=parent.lease_id,
        timeout_seconds=1,
    )
    state_path = state_dir / "resource-governor.json"
    payload = json.loads(state_path.read_text(encoding="utf-8"))
    child = next(
        item for item in payload["leases"].values()
        if item["parent_lease_id"] == parent.lease_id
    )
    child["vector"]["memory_bytes"] = 81
    state_path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="父子守恒"):
        ResourceGovernor(_config(state_dir))


def test_runtime_uses_parent_lease_reports_resource_usage_and_releases_on_failure(tmp_path: Path) -> None:
    definition = build_mainline_operator_manifest().require_operator(
        "data.catalog.admission", "1.0.0"
    )
    node = NodeSpec(
        "admission",
        definition.implementation_ref.implementation_id,
        (),
        tuple((item.port, item.artifact_type) for item in definition.output_schema),
        ResourceBudget(3 * 1024**3, 1, 1024 * 1024, 30),
        RetryPolicy(2, ("operator_execution_failed",)),
        CheckpointPolicy.REQUIRED,
        PartitionSpec(False),
        configuration_hash="f" * 64,
    )
    dag = DagSpec("governed-runtime", (node,), ())
    governor = ResourceGovernor(ResourceGovernorConfig(
        tmp_path / "governor",
        ResourceVector(3 * 1024**3, 2, 2 * 1024 * 1024, 2),
        stale_after_seconds=5,
        poll_interval_seconds=0.01,
    ))
    audit = AuditEnvironmentManifest.capture(
        build_artifact_digest="a" * 64,
        dependency_distribution_digests={"numpy": "b" * 64},
    )
    service = RuntimeExecutionService(
        audit_environment=audit,
        numerical_backend_names=("numpy",),
        resource_governor=governor,
        resource_timeout_seconds=1,
    )

    active_vectors = []

    def action(context):
        assert context.resource_governor is governor
        assert context.resource_lease is not None
        assert context.effective_resource_budget == node.resource_budget
        active_vectors.extend(
            item["vector"]
            for item in governor.snapshot()["leases"]
            if item["status"] == "active"
        )
        return RuntimeNodeValue.inline(
            name="admission",
            artifact_type=context.node.output_types[0][1],
            content=b"admitted",
        )

    with _patched_runtime_adapters(dag, action):
        result = service.execute(
            dag=dag,
            environment=None,
            run_root=tmp_path / "success",
            project_id="real-small-window",
            root_seed=7,
            fixed_clock="2026-07-26T00:00:00+08:00",
            process_slots_by_node={"admission": 2},
        )
    assert result["resource_governance_hash"] == governor.identity_hash
    assert active_vectors == [
        ResourceVector(
            node.resource_budget.memory_bytes,
            node.resource_budget.cpu_slots,
            node.resource_budget.temp_bytes,
            2,
        ).to_dict()
    ]
    events = EventStore(tmp_path / "success").read_events()
    assert [
        event.payload["status"]
        for event in events
        if event.kind == "node_status_changed" and event.node_id == "admission"
    ] == ["pending", "ready", "waiting_for_resources", "running", "succeeded"]
    assert [
        event.payload["status"]
        for event in events
        if event.kind == "attempt_status_changed"
        and event.node_id == "admission"
    ] == [
        "pending",
        "admitted",
        "ready",
        "waiting_for_resources",
        "running",
        "succeeded",
    ]
    waiting = next(
        event
        for event in events
        if event.kind == "node_status_changed"
        and event.payload["status"] == "waiting_for_resources"
    )
    running = next(
        event
        for event in events
        if event.kind == "node_status_changed"
        and event.payload["status"] == "running"
    )
    assert waiting.payload["requested_resources"] == active_vectors[0]
    assert type(running.payload["wait_milliseconds"]) is int
    assert running.payload["wait_milliseconds"] >= 0
    assert not [item for item in governor.snapshot()["leases"] if item["status"] == "active"]
    committed = next(event for event in events if event.kind == "checkpoint_committed")
    assert committed.payload["resource_usage"]["max_processes"] >= 1
    assert not (governor.config.state_dir / "observations.jsonl").exists()

    def fail(_context):
        raise RuntimeError("boom")

    with _patched_runtime_adapters(dag, fail), pytest.raises(RuntimeWorkerError):
        service.execute(
            dag=dag,
            environment=None,
            run_root=tmp_path / "failed",
            project_id="failed-small-window",
            root_seed=7,
            fixed_clock="2026-07-26T00:00:00+08:00",
            process_slots_by_node={"admission": 1},
        )
    assert not [item for item in governor.snapshot()["leases"] if item["status"] == "active"]


def test_state_directory_inside_repository_is_rejected() -> None:
    repository = Path(__file__).resolve().parents[2]
    with pytest.raises(RuntimeAdmissionError, match="仓库外"):
        ResourceGovernorConfig(
            repository / "tmp-resource-governor",
            ResourceVector(1, 1, 1, 1),
        )


def test_resource_sampler_records_unavailable_without_interrupting_work(
    tmp_path: Path,
    monkeypatch,
) -> None:
    import research_pipeline.runtime.resource_governor as resource_governor

    def unavailable_process(_pid: int):
        raise psutil.AccessDenied(pid=_pid)

    monkeypatch.setattr(resource_governor.psutil, "Process", unavailable_process)
    with ResourceUsageSampler(tmp_path) as sampler:
        (tmp_path / "work.bin").write_bytes(b"work")

    assert sampler.measurement_status == "measurement_unavailable"
    assert sampler.peak_rss_bytes == 0
    assert sampler.peak_scratch_bytes >= 4


def test_resource_sampler_excludes_preexisting_runtime_descendants(
    tmp_path: Path,
    monkeypatch,
) -> None:
    import research_pipeline.runtime.resource_governor as resource_governor

    class Process:
        def __init__(self, pid: int, created_at: float, rss: int) -> None:
            self.pid = pid
            self._created_at = created_at
            self._rss = rss

        def create_time(self) -> float:
            return self._created_at

        def memory_info(self):
            return SimpleNamespace(rss=self._rss)

        def is_running(self) -> bool:
            return True

    baseline_helper = Process(2, 2.0, 200)
    attempt_worker = Process(3, 3.0, 300)
    descendants = [baseline_helper]

    class Root(Process):
        def children(self, *, recursive: bool):
            assert recursive is True
            return list(descendants)

    root = Root(1, 1.0, 100)
    clock = SimpleNamespace(now=10.)
    monkeypatch.setattr(resource_governor, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(resource_governor.os, "getpid", lambda: 1)
    monkeypatch.setattr(resource_governor.psutil, "Process", lambda pid: root if pid == 1 else next(item for item in descendants if item.pid == pid))
    monkeypatch.setattr(resource_governor.psutil, "_ppid_map", lambda: {item.pid: 1 for item in descendants})
    sampler = ResourceUsageSampler(tmp_path)

    sampler._sample()
    descendants.append(attempt_worker)
    clock.now += .051
    sampler._sample()

    assert sampler.measurement_status == "available"
    assert sampler.max_processes == 2
    assert sampler.peak_rss_bytes == 400


@pytest.mark.parametrize("force_boundary", [False, True])
def test_resource_sampler_survives_staging_directory_atomic_move(tmp_path, monkeypatch, force_boundary):
    import research_pipeline.runtime.resource_governor as resource_governor

    staging = tmp_path / "staging"
    staging.mkdir()
    (staging / "output.bin").write_bytes(b"committed")
    (tmp_path / "stable.bin").write_bytes(b"stable!")
    original = resource_governor.os.scandir
    clock = SimpleNamespace(now=10.)
    monkeypatch.setattr(resource_governor, "time", SimpleNamespace(monotonic=lambda: clock.now))
    moved = False

    def move_before_descent(path):
        nonlocal moved
        if Path(path) == staging and not moved:
            staging.rename(tmp_path / "committed")
            moved = True
        return original(path)

    monkeypatch.setattr(resource_governor.os, "scandir", move_before_descent)
    sampler = ResourceUsageSampler(tmp_path)
    sampler._sample()
    assert moved
    assert sampler.peak_scratch_bytes >= 7
    if force_boundary:
        sampler._sample(force_scratch=True)
    else:
        clock.now += 1.001
        sampler._sample()
    assert sampler.peak_scratch_bytes == 16
    assert sampler.measurement_status == "available"


@pytest.mark.parametrize("exit_stage", ["identity", "memory"])
def test_resource_sampler_accepts_exited_worker(tmp_path, monkeypatch, exit_stage):
    import research_pipeline.runtime.resource_governor as resource_governor

    class Exited:
        pid = 2

        def create_time(self):
            if exit_stage == "identity":
                raise psutil.NoSuchProcess(self.pid)
            return 2.0

        def memory_info(self):
            raise psutil.NoSuchProcess(self.pid)

    class Root:
        pid = 1

        def create_time(self):
            return 1.0

        def children(self, *, recursive):
            return [Exited()]

        def memory_info(self):
            return SimpleNamespace(rss=100)

    monkeypatch.setattr(resource_governor.os, "getpid", lambda: 1)
    monkeypatch.setattr(resource_governor.psutil, "Process", lambda pid: Root() if pid == 1 else Exited())
    monkeypatch.setattr(resource_governor.psutil, "_ppid_map", lambda: {2: 1})
    sampler = ResourceUsageSampler(tmp_path)
    sampler._baseline_descendants = frozenset()
    sampler._sample()
    assert sampler.measurement_status == "available"
    assert sampler.peak_rss_bytes == 100
