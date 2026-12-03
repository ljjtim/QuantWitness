"""采样交接的独占、嵌套恢复和真实 Worker 硬预算。"""
from dataclasses import replace
import json
import sys
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import psutil
import pytest

from research_pipeline.platform import process_resources as platform
from research_pipeline.runtime import project_operator_runtime as runtime
from research_pipeline.runtime.contracts import ResourceBudget
from research_pipeline.runtime.errors import RuntimeWorkerError
from research_pipeline.runtime.resource_governor import ResourceUsageSampler


def test_nested_samplers_restore_owner_after_exception(tmp_path):
    root = tmp_path / "attempt"
    root.mkdir()
    with ResourceUsageSampler(root, interval_seconds=0.01) as outer:
        with platform._project_sampling_scope(root) as owner:
            assert owner is outer
            with ResourceUsageSampler(root, interval_seconds=0.01) as inner:
                with pytest.raises(ValueError):
                    with platform._project_sampling_scope(root) as owner:
                        assert owner is inner
                        with platform._project_sampling_scope(root) as nested:
                            assert nested is inner
                        raise ValueError("项目异常退出")
                assert not inner._stop.is_set()
            assert not inner._thread.is_alive()
            with platform._project_sampling_scope(root) as restored:
                assert restored is outer
            with platform._project_sampling_scope(tmp_path / "other") as unrelated:
                assert unrelated is None
    assert not outer._thread.is_alive()
    with platform._project_sampling_scope(root) as owner:
        assert owner is None


def test_sampler_registration_does_not_cross_threads(tmp_path):
    with ResourceUsageSampler(tmp_path):
        owners = []

        def inspect():
            with platform._project_sampling_scope(tmp_path) as owner:
                owners.append(owner)

        thread = threading.Thread(target=inspect)
        thread.start()
        thread.join(timeout=2)
        assert not thread.is_alive()
        assert owners == [None]


def test_supervisor_handoff_suspends_background_scans_and_resumes(tmp_path, monkeypatch):
    samples = []
    original = ResourceUsageSampler._sample_unlocked

    def sample(self, **kwargs):
        samples.append(threading.get_ident())
        return original(self)

    monkeypatch.setattr(ResourceUsageSampler, "_sample_unlocked", sample)
    with ResourceUsageSampler(tmp_path, interval_seconds=0.01) as sampler:
        with pytest.raises(ValueError):
            with platform._project_sampling_scope(tmp_path) as owner:
                assert owner is sampler
                before = len(samples)
                time.sleep(0.06)
                assert len(samples) == before
                raise ValueError("交接中断")
        resumed = len(samples)
        deadline = time.monotonic() + 2
        while len(samples) == resumed and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(samples) > resumed
    assert not sampler._thread.is_alive()


def test_shared_sample_walks_overlapping_directories_once(tmp_path, monkeypatch):
    attempt = tmp_path / "attempt"
    stage = tmp_path / "stage"
    attempt.mkdir()
    stage.mkdir()
    first, second = attempt / "a.bin", stage / "b.bin"
    first.write_bytes(b"a" * 31)
    second.write_bytes(b"b" * 19)
    scans = []
    scandir = platform.os.scandir

    def observed_scandir(path):
        scans.append(Path(path))
        return scandir(path)

    sampler = ResourceUsageSampler(tmp_path, additional_scratch_roots=(stage,))
    monkeypatch.setattr(platform.os, "scandir", observed_scandir)
    rss, count, size = sampler.sample_project_usage(None, {}, (attempt,))
    assert rss > 0 and count == 1 and size == 31
    assert sampler.peak_scratch_bytes == 50
    assert set(scans) == {tmp_path, attempt, stage}
    assert len(scans) == 3


def test_scratch_measurement_recounts_growth_removal_and_missing_roots(tmp_path):
    parent = tmp_path / "parent"
    child = parent / "child"
    child.mkdir(parents=True)
    sibling = tmp_path / "sibling"
    sibling.mkdir()
    missing = tmp_path / "missing"
    first, second, third = parent / "a", child / "b", sibling / "c"
    first.write_bytes(b"a" * 7)
    second.write_bytes(b"b" * 11)
    third.write_bytes(b"c" * 13)
    roots = (parent, child, sibling, missing)
    assert platform._measure_scratch_scopes(roots) == {parent: 18, child: 11, sibling: 13, missing: 0}
    second.write_bytes(b"b" * 23)
    first.unlink()
    assert platform._measure_scratch_scopes(roots) == {parent: 23, child: 23, sibling: 13, missing: 0}


def test_shared_measurement_failure_remains_unavailable(tmp_path, monkeypatch):
    sampler = ResourceUsageSampler(tmp_path)

    def unavailable(*args):
        raise psutil.AccessDenied()

    import research_pipeline.runtime.resource_governor as governor_module
    with monkeypatch.context() as scope:
        scope.setattr(governor_module, "_project_process_usage", unavailable)
        with pytest.raises(psutil.AccessDenied):
            sampler.sample_project_usage(None, {}, (tmp_path,))
    sampler._sample()
    assert sampler.measurement_status == "measurement_unavailable"


def _registry(root, body):
    from research_pipeline.extensions import (
        AdmittedProjectOperatorRegistry, OperatorSpec, PortSpec,
        compile_project_operator_bundle, project_source_hash, verify_project_operator_bundle,
    )
    source = root / "source"
    source.mkdir(parents=True)
    code = (
        "import hashlib, os, subprocess, sys, time\n"
        "def run(context, inputs, output_root):\n" + body +
        "    content = b'passed'\n"
        "    (output_root / 'value.bin').write_bytes(content)\n"
        "    return {'port': 'output', 'artifact_type': 'project.resource.output', "
        "'relative_path': 'value.bin', 'content_hash': hashlib.sha256(content).hexdigest(), "
        "'schema_hash': hashlib.sha256(b'resource').hexdigest(), 'byte_size': len(content)}\n"
    )
    (source / "check.py").write_text(code, encoding="utf-8")
    spec = OperatorSpec.build(
        operator_id="project.resource.handoff", operator_version="1.0.0",
        input_ports=(), output_ports=(PortSpec("output", "project.resource.output"),),
        parameters=(), strategy_roles=(), resource_profile=ResourceBudget(2 * 1024**3, 1, 8 * 1024**2, 20).to_dict(),
        determinism_mode="deterministic", seed_policy="none", code_hash=project_source_hash(source), pit_capabilities=(),
    )
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=root / "bundles", project_id="resource-handoff",
        operator_spec=spec, entry_module="check", entry_function="run", dependency_lock={},
        registered_operator_specs=(), project_artifact_types=("project.resource.output",),
    )
    return AdmittedProjectOperatorRegistry(
        builtin_registry=SimpleNamespace(operator_specs=(), strategy_specs=(), registry_hash="a" * 64),
        bundles=((bundle, verify_project_operator_bundle(bundle)),),
    )


def _worker_process_limits():
    executable = Path(sys.executable).resolve()
    base = Path(getattr(sys, "_base_executable", sys.executable)).resolve()
    minimum = 2 + int(executable != base)
    # 正常包络预留冷启动辅助进程，越界用例生成足以超过整个包络的子进程。
    return minimum, minimum + 2


@pytest.mark.parametrize("resource", ["success", "memory", "temp", "process", "deadline"])
def test_real_worker_handoff_keeps_hard_resource_termination(tmp_path, monkeypatch, resource):
    minimum_processes, process_slots = _worker_process_limits()
    body = {
        "success": "    time.sleep(0.1)\n",
        "memory": "    allocation = bytearray(192 * 1024**2)\n    time.sleep(30)\n",
        "temp": "    (output_root / 'large.bin').write_bytes(b'x' * (2 * 1024**2))\n    time.sleep(30)\n",
        "process": f"    children = [subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']) for _ in range({process_slots})]\n    time.sleep(30)\n",
        "deadline": "    time.sleep(30)\n",
    }[resource]
    registry = _registry(tmp_path / "project", body)
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    budget = ResourceBudget(3 * 1024**3, 1, 1024**2, 15)
    if resource == "memory":
        budget = replace(budget, memory_bytes=psutil.Process().memory_info().rss + 128 * 1024**2)
    if resource == "deadline":
        budget = replace(budget, wall_seconds=1)
    samples = []
    processes = []
    original = runtime.subprocess.Popen

    def start(*args, **kwargs):
        process = original(*args, **kwargs)
        processes.append(process)
        return process

    class MeasuredSampler(ResourceUsageSampler):
        def sample_project_usage(self, *args, **kwargs):
            reading = super().sample_project_usage(*args, **kwargs)
            identities = []
            for pid in set(args[1]) | ({args[0]} if args[0] is not None else set()):
                try:
                    process = psutil.Process(pid)
                    identities.append({"pid": pid, "name": process.name()})
                except psutil.NoSuchProcess:
                    pass
            samples.append({"rss": reading[0], "processes": reading[1], "temp": reading[2], "identities": identities})
            return reading

    monkeypatch.setattr(runtime.subprocess, "Popen", start)
    failure = None
    started = time.monotonic()
    with MeasuredSampler(attempt, interval_seconds=0.01) as sampler:
        try:
            result = runtime.execute_project_worker_attempt(
                registry=registry, implementation_id=next(iter(registry.implementation_identities)),
                node_id="resource", run_id="resource-run", attempt_id="attempt", attempt_root=attempt,
                inputs=(), parameters={}, fixed_clock="2026-10-19T00:00:00+08:00",
                root_seed=0, budget=budget, process_slots=process_slots,
            )
        except RuntimeWorkerError as exc:
            failure = exc
    elapsed = time.monotonic() - started
    evidence = {"resource": resource, "budget": budget.to_dict(), "process_slots": process_slots,
                "elapsed_seconds": elapsed, "samples": samples,
                "error_code": None if failure is None else failure.error_code}
    (tmp_path / "measurements.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    assert samples
    assert processes and all(process.poll() is not None for process in processes)
    assert not sampler._thread.is_alive()
    assert sampler.measurement_status == "available"
    assert not (attempt / "task.json").exists()
    if resource == "success":
        assert failure is None
        assert result.outputs[0].path.read_bytes() == b"passed"
        assert sampler.max_processes >= minimum_processes
    else:
        expected = {"memory": "project_worker_resource_exceeded", "temp": "project_worker_resource_exceeded",
                    "process": "project_worker_process_slots_exceeded", "deadline": "heartbeat_timeout"}[resource]
        assert failure is not None and failure.error_code == expected
        assert elapsed < 15
        result_path = attempt / "result.json"
        result_text = result_path.read_text(encoding="utf-8").strip() if result_path.is_file() else ""
        assert not result_text or json.loads(result_text).get("status") != "succeeded"
        if resource in {"memory", "temp"}:
            name = "memory_bytes" if resource == "memory" else "temp_bytes"
            assert failure.failure_payload["exceeded"][name]["actual"] > failure.failure_payload["exceeded"][name]["limit"]
        if resource == "process":
            assert sampler.max_processes > process_slots
        if resource == "deadline":
            assert elapsed >= budget.wall_seconds


@pytest.mark.parametrize("excess", [0, 1])
def test_real_worker_temp_exact_boundary_with_shared_sampling(tmp_path, excess):
    body = (
        "    root = output_root.parent\n"
        "    used = sum((root / directory / name).stat().st_size for directory, _, files in os.walk(root) for name in files)\n"
        "    padding = output_root / 'padding.bin'\n"
        f"    padding.write_bytes(b'x' * (context.effective_resource_budget['temp_bytes'] - used + {excess}))\n"
        "    time.sleep(1.2)\n"
        "    padding.unlink()\n"
    )
    registry = _registry(tmp_path / "project", body)
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    budget = ResourceBudget(3 * 1024**3, 1, 1024**2, 10)
    values = []

    class BoundarySampler(ResourceUsageSampler):
        def sample_project_usage(self, *args, **kwargs):
            measured = super().sample_project_usage(*args, **kwargs)
            values.append(measured[2])
            return measured

    with BoundarySampler(attempt, interval_seconds=0.01) as sampler:
        def execute():
            return runtime.execute_project_worker_attempt(
                registry=registry, implementation_id=next(iter(registry.implementation_identities)),
                node_id="resource", run_id="resource-run", attempt_id="attempt", attempt_root=attempt,
                inputs=(), parameters={}, fixed_clock="2026-10-19T00:00:00+08:00", root_seed=0,
                budget=budget, process_slots=_worker_process_limits()[1],
            )
        if excess:
            with pytest.raises(RuntimeWorkerError) as error:
                execute()
            assert error.value.error_code == "project_worker_resource_exceeded"
            assert error.value.failure_payload["exceeded"]["temp_bytes"] == {
                "actual": budget.temp_bytes + 1, "limit": budget.temp_bytes,
            }
        else:
            assert execute().outputs[0].path.read_bytes() == b"passed"
    assert max(values) == budget.temp_bytes + excess
    assert sampler.peak_scratch_bytes == budget.temp_bytes + excess
    (tmp_path / "boundary.json").write_text(json.dumps({"limit": budget.temp_bytes, "excess": excess,
                                                      "actual_peak": max(values)}), encoding="utf-8")


def test_background_skips_fresh_project_sample_and_resumes_when_due(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import research_pipeline.runtime.resource_governor as governor
    clock = SimpleNamespace(now=1.0)
    monkeypatch.setattr(governor, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(governor, "_project_process_usage", lambda *args: (123, 2))
    monkeypatch.setattr(governor, "_measure_scratch_scopes", lambda roots: dict.fromkeys(roots, 7))
    monkeypatch.setattr(governor.psutil, "Process", lambda pid: SimpleNamespace(create_time=lambda: 1.))
    sampler = ResourceUsageSampler(tmp_path, interval_seconds=0.05)
    assert sampler.sample_project_usage(12345, {}, (tmp_path,)) == (123, 2, 7)
    assert sampler.peak_rss_bytes == 123 and sampler.max_processes == 2
    samples = []
    times = iter((1.02, 1.051, None))

    def wait(interval):
        assert interval == 0.05
        at = next(times)
        if at is None:
            return True
        clock.now = at
        return False

    sampler._stop = SimpleNamespace(wait=wait)
    monkeypatch.setattr(sampler, "_sample", lambda: samples.append(clock.now))
    sampler._run()
    assert samples == [1.051]
