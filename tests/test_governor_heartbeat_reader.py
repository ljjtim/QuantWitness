"""公开状态读取与并发租约续期共用事务锁。"""
import threading
from types import SimpleNamespace

import pytest

from research_pipeline.runtime.resource_governor import ResourceVector
from research_pipeline.runtime.resource_pool import (
    ResourceGovernor, ResourceGovernorConfig, read_resource_governor_state,
)
from research_pipeline.runtime.errors import RuntimeIntegrityError


def governor(tmp_path):
    return ResourceGovernor(ResourceGovernorConfig(
        tmp_path, ResourceVector(100, 2, None, 5), stale_after_seconds=30,
        poll_interval_seconds=0.01))


def test_two_heartbeat_threads_with_public_reader(tmp_path):
    g = governor(tmp_path)
    parent = g.acquire(owner_id="parent", vector=g.config.capacity, timeout_seconds=2)
    child = g.acquire(owner_id="child", vector=ResourceVector(50, 1, None, 2),
                      parent_lease_id=parent.lease_id, timeout_seconds=2)
    barrier = threading.Barrier(3)
    errors, counts = [], [0, 0, 0]
    def heartbeat(index, lease):
        try:
            barrier.wait()
            for _ in range(100):
                g.heartbeat(lease)
                counts[index] += 1
        except BaseException as exc:
            errors.append(exc)
    def read():
        try:
            barrier.wait()
            for _ in range(100):
                state = read_resource_governor_state(g.config)
                assert state is not None
                counts[2] += 1
        except BaseException as exc:
            errors.append(exc)
    threads = [threading.Thread(target=heartbeat, args=(0, parent)),
               threading.Thread(target=heartbeat, args=(1, child)), threading.Thread(target=read)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    assert counts == [100, 100, 100]
    state_path = tmp_path / "resource-governor.json"
    before = state_path.read_bytes()
    read_resource_governor_state(g.config)
    assert state_path.read_bytes() == before
    g.release(child)
    g.release(parent)


@pytest.mark.parametrize("main_fails", [False, True])
def test_heartbeat_error_remains_explicit_when_execution_also_fails(tmp_path, monkeypatch, main_fails):
    g = governor(tmp_path)
    # 缩短测试等待，不改变生产过期时间合同。
    object.__setattr__(g.config, "stale_after_seconds", 0.03)
    failed = threading.Event()
    heartbeat_error = PermissionError("状态原子替换失败")
    main_error = ValueError("节点执行失败")
    def fail(lease):
        failed.set()
        raise heartbeat_error
    monkeypatch.setattr(g, "heartbeat", fail)
    expected = ValueError if main_fails else RuntimeIntegrityError
    with pytest.raises(expected) as caught:
        with g.maintained_lease(SimpleNamespace(sequence=1, lease_id="test", parent_lease_id=None)):
            assert failed.wait(2)
            if main_fails:
                raise main_error
    assert caught.value.__cause__ is heartbeat_error
    if main_fails:
        assert caught.value is main_error


def test_child_heartbeat_renews_live_ancestors_in_same_transaction(tmp_path, monkeypatch):
    import time
    g = governor(tmp_path)
    parent = g.acquire(owner_id="parent", vector=g.config.capacity, timeout_seconds=2)
    child = g.acquire(owner_id="child", vector=ResourceVector(50, 1, None, 2),
                      parent_lease_id=parent.lease_id, timeout_seconds=2)
    with g._locked_state() as state:
        state["leases"][parent.lease_id]["heartbeat_epoch"] = time.time() - 20
    g.heartbeat(child)
    assert g.reap_stale() == ()
    with g._locked_state() as hot:
        assert hot["leases"][parent.lease_id]["heartbeat_epoch"] == hot["leases"][child.lease_id]["heartbeat_epoch"]
    g.release(parent)


def test_failed_parent_maintenance_stops_child_checks_and_renewal(tmp_path, monkeypatch):
    from research_pipeline.runtime.errors import RuntimeWorkerError
    g = governor(tmp_path)
    parent = g.acquire(owner_id="parent", vector=g.config.capacity, timeout_seconds=2)
    child = g.acquire(owner_id="child", vector=ResourceVector(50, 1, None, 2),
                      parent_lease_id=parent.lease_id, timeout_seconds=2)
    object.__setattr__(g.config, "stale_after_seconds", 0.03)
    failed = threading.Event()
    original = g.heartbeat
    error = PermissionError("状态替换拒绝")
    def heartbeat(lease):
        if lease == parent:
            failed.set()
            raise error
        return original(lease)
    monkeypatch.setattr(g, "heartbeat", heartbeat)
    with pytest.raises(RuntimeIntegrityError, match="PermissionError: 状态替换拒绝"):
        with g.maintained_lease(parent):
            assert failed.wait(2)
            # 等待后台记录首因，不依赖线程切换先后。
            import time
            deadline = time.monotonic() + 2
            while True:
                try:
                    g.check_lease_health(child)
                except RuntimeWorkerError as exc:
                    assert exc.__cause__ is error
                    assert exc.error_code == "resource_lease_failed"
                    break
                assert time.monotonic() < deadline
                time.sleep(0.001)
            with pytest.raises(RuntimeWorkerError, match="状态替换拒绝"):
                original(child)
            from research_pipeline.runtime.contracts import ResourceBudget
            from research_pipeline.runtime.operator_runtime import RuntimeNodeContext
            context = RuntimeNodeContext(
                node=None, inputs={}, work_dir=tmp_path, external_store=None,
                root_seed=1, fixed_clock="2026-11-09T00:00:00+08:00",
                effective_resource_budget=ResourceBudget(100, 1, None, 0),
                resource_governor=g, resource_lease=child,
            )
            with pytest.raises(RuntimeWorkerError, match="状态替换拒绝"):
                context.remaining_resource_budget()


def test_same_path_governors_share_bounded_local_transaction_lock(tmp_path):
    from research_pipeline.runtime.resource_pool import _local_state_lock
    g = governor(tmp_path)
    other = governor(tmp_path)
    entered = threading.Event()
    finished = threading.Event()
    def transaction():
        entered.set()
        with other._locked_state():
            finished.set()
    with _local_state_lock(g.config.state_dir):
        thread = threading.Thread(target=transaction)
        thread.start()
        assert entered.wait(2)
        assert not finished.wait(0.03)
    thread.join(2)
    assert finished.is_set()


def test_failed_heartbeat_cancels_running_spawn_before_long_task_finishes(tmp_path, monkeypatch):
    import multiprocessing
    import time
    from research_pipeline.runtime.contracts import ResourceBudget
    from research_pipeline.runtime.dag_parallel import _Running, drive_dag
    from research_pipeline.runtime.errors import RuntimeWorkerError
    from research_pipeline.runtime.scheduler import ExecutionMode
    g = governor(tmp_path)
    lease = g.acquire(owner_id="run", vector=g.config.capacity, timeout_seconds=2)
    object.__setattr__(g.config, "stale_after_seconds", 0.03)
    original_error = PermissionError("心跳事务写入失败")
    def fail(_):
        raise original_error
    monkeypatch.setattr(g, "heartbeat", fail)
    process = multiprocessing.get_context("spawn").Process(target=time.sleep, args=(60,))
    parent, child = multiprocessing.get_context("spawn").Pipe()
    budget = ResourceBudget(1024**3, 1, None, 0)
    call = SimpleNamespace(node_context=SimpleNamespace(resource_governor=g, resource_lease=lease))
    def start(_):
        process.start()
        child.close()

        deadline = time.monotonic() + 2
        while True:
            try:
                g.check_lease_health(lease)
            except RuntimeWorkerError:
                break
            assert time.monotonic() < deadline
            time.sleep(0.001)
        return _Running(call, process, parent, ())
    call.start = start
    def task(*_):
        yield call
    dag = SimpleNamespace(topological_order=lambda: ("long",), edges=())
    began = time.monotonic()
    try:
        with pytest.raises(RuntimeWorkerError, match="PermissionError: 心跳事务写入失败") as caught:
            with g.maintained_lease(lease):
                drive_dag(dag=dag, task=task, outputs={}, mode=ExecutionMode.BOUNDED_PARALLEL,
                          workers=1, ledger=None, budgets={"long": budget},
                          process_slots={"long": 2}, process_capacity=4,
                          exclusive=lambda _: False, memory_capacity=8 * 1024**3,
                          supervisor_memory_bytes=0)
        assert caught.value.__cause__ is original_error
        assert process.exitcode is not None
        assert not process.is_alive()
        assert time.monotonic() - began < 10
    finally:
        if process.pid is not None and process.is_alive():
            process.terminate()
            process.join(5)
        parent.close()
        child.close()


@pytest.mark.parametrize("scope", ["run", "node"])
@pytest.mark.parametrize("execution_fails", [False, True])
def test_lease_release_preserves_execution_failure_and_rejects_success(
    caplog, scope, execution_fails,
):
    from contextlib import ExitStack, nullcontext
    import sys
    from research_pipeline.runtime.node_attempt_executor import (
        _release_resource_lease, _resource_lease_cleanup,
    )
    primary = ValueError("节点原始失败")
    secondary = PermissionError("租约状态写入失败")
    released = []
    lease = SimpleNamespace(lease_id="lease")
    def release(value):
        released.append(value)
        raise secondary
    def execute(*args, **kwargs):
        if execution_fails:
            raise primary
        return "succeeded"
    g = SimpleNamespace(release=release, acquire=lambda **kwargs: lease,
                        maintained_lease=lambda _: nullcontext())
    expected = primary if execution_fails else secondary
    with pytest.raises(type(expected)) as caught:
        if scope == "run":
            with ExitStack() as stack:
                stack.enter_context(_resource_lease_cleanup(g, lease))
                execute()
        else:
            try:
                execute()
            finally:
                _release_resource_lease(g, lease, sys.exc_info()[1])
    assert caught.value is expected
    assert released == [lease]
    if execution_fails:
        assert "PermissionError: 租约状态写入失败" in caplog.text
