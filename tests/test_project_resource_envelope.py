"""项目 Worker 的资源包络回归。"""
from __future__ import annotations

from types import SimpleNamespace
import json
import os

import psutil
import pytest

from research_pipeline.runtime.contracts import ResourceBudget
from research_pipeline.runtime import project_operator_runtime as operator_runtime


BUDGET = ResourceBudget(2 * 1024**3, 1, 32 * 1024**2, 20)


def test_parent_and_worker_rss_use_same_process_scope(monkeypatch):
    parent = SimpleNamespace(memory_info=lambda: SimpleNamespace(rss=80))
    child = SimpleNamespace(pid=3, create_time=lambda: 1.0,
                            children=lambda recursive: [],
                            memory_info=lambda: SimpleNamespace(rss=5))
    worker = SimpleNamespace(pid=2, create_time=lambda: 0.0, children=lambda recursive: [child],
                             memory_info=lambda: SimpleNamespace(rss=30))
    monkeypatch.setattr(operator_runtime.psutil, "Process", lambda pid: parent if pid == os.getpid() else child if pid == 3 else worker)
    monkeypatch.setattr(operator_runtime.psutil, "_ppid_map", lambda: {3: 2})
    observed = {}
    rss, count = operator_runtime._project_process_usage(2, observed)
    assert 30 + 5 < 100 < rss
    assert (rss, count, observed) == (115, 3, {3: 1.0})


@pytest.mark.parametrize("memory_limit,temp_usage", [
    (100, 1), (1_000, 1_000_001), (100, 1_000_001),
])
def test_operator_rejects_combined_parent_worker_budget(
    tmp_path, monkeypatch, capsys, memory_limit, temp_usage,
):
    from research_pipeline.extensions import (
        OperatorSpec, PortSpec, AdmittedProjectOperatorRegistry,
        compile_project_operator_bundle, project_source_hash,
        verify_project_operator_bundle,
    )
    from research_pipeline.runtime.errors import RuntimeWorkerError
    source = tmp_path / "source"
    source.mkdir()
    (source / "check.py").write_text(
        "import time\ndef run(context, inputs, output_root):\n    time.sleep(5)\n",
        encoding="utf-8",
    )
    budget = ResourceBudget(memory_limit, 1, 1_000_000, 10)
    spec = OperatorSpec.build(
        operator_id="project.resource.check", operator_version="1.0.0",
        input_ports=(), output_ports=(PortSpec("output", "project.resource.output"),),
        parameters=(), strategy_roles=(), resource_profile=budget.to_dict(),
        determinism_mode="deterministic", seed_policy="none",
        code_hash=project_source_hash(source), pit_capabilities=(),
    )
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=tmp_path / "bundles", project_id="resource-test",
        operator_spec=spec, entry_module="check", entry_function="run", dependency_lock={},
        registered_operator_specs=(), project_artifact_types=("project.resource.output",),
    )
    registry = AdmittedProjectOperatorRegistry(
        builtin_registry=SimpleNamespace(operator_specs=(), strategy_specs=(), registry_hash="a"*64),
        bundles=((bundle, verify_project_operator_bundle(bundle)),),
    )
    original = operator_runtime.psutil.Process
    def measured(pid):
        rss = 80 if pid == os.getpid() else 30
        return SimpleNamespace(
            pid=pid, create_time=lambda: 1.0,
            children=lambda recursive: [], memory_info=lambda: SimpleNamespace(rss=rss),
        )
    # 清理仍使用真实进程，只把被监督的RSS固定到能区分父子范围的数值。
    original_map = operator_runtime.psutil._ppid_map
    original_sample = operator_runtime._project_process_usage
    def sample(pid, observed):
        monkeypatch.setattr(operator_runtime.psutil, "Process", measured)
        monkeypatch.setattr(operator_runtime.psutil, "_ppid_map", lambda: {})
        try:
            return original_sample(pid, observed)
        finally:
            monkeypatch.setattr(operator_runtime.psutil, "Process", original)
            monkeypatch.setattr(operator_runtime.psutil, "_ppid_map", original_map)
    monkeypatch.setattr(operator_runtime, "_project_process_usage", sample)
    monkeypatch.setattr(operator_runtime, "_measure_attempt_tree_bytes", lambda root: temp_usage)
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    with pytest.raises(RuntimeWorkerError) as captured:
        operator_runtime.execute_project_worker_attempt(
            registry=registry, implementation_id=next(iter(registry.implementation_identities)),
            node_id="check", run_id="run", attempt_id="attempt", attempt_root=attempt,
            inputs=(), parameters={}, fixed_clock="2026-01-01T00:00:00+00:00",
            root_seed=0, budget=budget, process_slots=2,
        )
    assert captured.value.error_code == "project_worker_resource_exceeded"
    expected = {
        name: {"actual": actual, "limit": limit}
        for name, actual, limit in (
            ("memory_bytes", 110, memory_limit),
            ("temp_bytes", temp_usage, 1_000_000),
        )
        if actual > limit
    }
    assert captured.value.failure_payload["exceeded"] == expected
    assert captured.value.failure_payload["process_cleanup_status"] == "complete"
    assert not (attempt / "result.json").exists()

    from research_pipeline.cli.result import execute_guarded

    def fail(_args):
        raise captured.value

    assert execute_guarded(SimpleNamespace(json=True), fail) == 1
    assert json.loads(capsys.readouterr().out)["data"]["exceeded"] == expected


def test_finished_descendant_does_not_fail_live_worker_measurement(monkeypatch):
    def exited():
        raise psutil.NoSuchProcess(3)
    child = SimpleNamespace(pid=3, create_time=exited)
    parent = SimpleNamespace(memory_info=lambda: SimpleNamespace(rss=80))
    worker = SimpleNamespace(pid=2, create_time=lambda: 0.0, children=lambda recursive: [child], memory_info=lambda: SimpleNamespace(rss=30))
    monkeypatch.setattr(operator_runtime.psutil, "Process", lambda pid: parent if pid == os.getpid() else worker)
    monkeypatch.setattr(operator_runtime.psutil, "_ppid_map", lambda: {3: 2})
    monkeypatch.setattr(operator_runtime.psutil, "Process", lambda pid: parent if pid == os.getpid() else child if pid == 3 else worker)
    assert operator_runtime._project_process_usage(2, {}) == (110, 2)


def _run_operator_case(tmp_path, budget=BUDGET):
    from research_pipeline.extensions import (
        OperatorSpec, PortSpec, AdmittedProjectOperatorRegistry,
        compile_project_operator_bundle, project_source_hash,
        verify_project_operator_bundle,
    )
    source = tmp_path / "source"
    source.mkdir()
    (source / "check.py").write_text(
        "import time\ndef run(context, inputs, output_root):\n    time.sleep(30)\n",
        encoding="utf-8",
    )
    spec = OperatorSpec.build(
        operator_id="project.resource.check", operator_version="1.0.0",
        input_ports=(), output_ports=(PortSpec("output", "project.resource.output"),),
        parameters=(), strategy_roles=(), resource_profile=budget.to_dict(),
        determinism_mode="deterministic", seed_policy="none",
        code_hash=project_source_hash(source), pit_capabilities=(),
    )
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=tmp_path / "bundles", project_id="resource-test",
        operator_spec=spec, entry_module="check", entry_function="run", dependency_lock={},
        registered_operator_specs=(), project_artifact_types=("project.resource.output",),
    )
    registry = AdmittedProjectOperatorRegistry(
        builtin_registry=SimpleNamespace(operator_specs=(), strategy_specs=(), registry_hash="a"*64),
        bundles=((bundle, verify_project_operator_bundle(bundle)),),
    )
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    return operator_runtime.execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="check", run_id="run", attempt_id="attempt", attempt_root=attempt,
        inputs=(), parameters={}, fixed_clock="2026-01-01T00:00:00+00:00",
        root_seed=0, budget=budget, process_slots=2,
    )


@pytest.mark.parametrize("interrupted", [False, True])
def test_operator_measurement_error_and_interrupt_always_reap_worker(tmp_path, monkeypatch, interrupted):
    from research_pipeline.runtime.errors import RuntimeWorkerError
    processes = []
    original = operator_runtime.subprocess.Popen
    def start(*args, **kwargs):
        process = original(*args, **kwargs)
        processes.append(process)
        return process
    def fail(*args):
        if interrupted:
            raise KeyboardInterrupt()
        raise OSError("无法测量临时目录")
    monkeypatch.setattr(operator_runtime.subprocess, "Popen", start)
    monkeypatch.setattr(operator_runtime, "_measure_attempt_tree_bytes", fail)
    with pytest.raises(KeyboardInterrupt if interrupted else RuntimeWorkerError) as error:
        _run_operator_case(tmp_path)
    if not interrupted:
        assert error.value.error_code == "project_worker_measurement_unavailable"
    assert processes and all(process.poll() is not None for process in processes)
    assert not (tmp_path / "attempt/task.json").exists()


@pytest.mark.parametrize("resource", ["memory", "temp"])
def test_operator_exit_boundary_still_checks_budget(tmp_path, monkeypatch, resource):
    from research_pipeline.runtime.errors import RuntimeWorkerError
    process = SimpleNamespace(pid=987654321, returncode=0, poll=lambda: 0)
    monkeypatch.setattr(operator_runtime.subprocess, "Popen", lambda *a, **k: process)
    monkeypatch.setattr(operator_runtime, "_terminate_process_tree", lambda *a, **k: "complete")
    samples = []
    def usage(pid, observed):
        samples.append(pid)
        return (BUDGET.memory_bytes + 1 if resource == "memory" else 1, 1)
    monkeypatch.setattr(operator_runtime, "_project_process_usage", usage)
    monkeypatch.setattr(operator_runtime, "_measure_attempt_tree_bytes", lambda root: BUDGET.temp_bytes + 1 if resource == "temp" else 1)
    with pytest.raises(RuntimeWorkerError) as error:
        _run_operator_case(tmp_path)
    assert error.value.error_code == "project_worker_resource_exceeded"
    assert samples == [None]


def test_cleanup_waits_for_killed_descendants_and_reports_survivors(monkeypatch):
    child = SimpleNamespace(pid=3, create_time=lambda: 1.0, children=lambda recursive: [], terminate=lambda: None, kill=lambda: None)
    parent = SimpleNamespace(pid=2, create_time=lambda: 0.0, children=lambda recursive: [child], terminate=lambda: None, kill=lambda: None)
    process = SimpleNamespace(pid=2, wait=lambda timeout: 0, poll=lambda: 0)
    monkeypatch.setattr(operator_runtime.psutil, "Process", lambda pid: parent if pid == 2 else child)
    waits = []
    def wait(targets, timeout):
        waits.append(timeout)
        return [], [child]
    monkeypatch.setattr(operator_runtime.psutil, "wait_procs", wait)
    assert operator_runtime._terminate_process_tree(process) == "direct_process_only"
    assert waits == [1.0, 2.0]
