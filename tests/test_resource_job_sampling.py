"""Windows完整Job成员采样、launcher计数与退出清理。"""
from __future__ import annotations

import ctypes
import json
import os
import subprocess
import sys
import time
from types import SimpleNamespace
import uuid
import venv

import psutil
import pytest

from research_pipeline.platform import process_resources as resources
from research_pipeline.runtime.resource_governor import ResourceUsageSampler


pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows Job采样")


def test_job_query_resizes_closes_and_rejects_query_failure(monkeypatch):
    closed = []
    calls = []

    class Call:
        def __init__(self, function):
            self.function = function

        def __call__(self, *args):
            return self.function(*args)

    def query(handle, info_class, buffer, size, returned):
        calls.append(size)
        header = (ctypes.c_uint32 * 2).from_buffer(buffer)
        if len(calls) == 1:
            header[:] = (12, 0)
            ctypes.set_last_error(234)
            return 0
        header[:] = (12, 12)
        (ctypes.c_size_t * 12).from_buffer(buffer, 8)[:] = tuple(range(100, 112))
        return 1

    api = SimpleNamespace(OpenJobObjectW=Call(lambda *args: 123),
        QueryInformationJobObject=Call(query), CloseHandle=Call(lambda handle: closed.append(handle)))
    monkeypatch.setattr(ctypes, "WinDLL", lambda *args, **kwargs: api)
    assert resources._windows_job_process_ids("test-job") == tuple(range(100, 112))
    assert len(calls) == 2 and calls[1] > calls[0]
    assert closed == [123]

    def fail(*args):
        ctypes.set_last_error(6)
        return 0

    api.QueryInformationJobObject = Call(fail)
    with pytest.raises(OSError):
        resources._windows_job_process_ids("test-job")
    assert closed == [123, 123]
    def not_started(*args):
        ctypes.set_last_error(2)
        return 0

    api.OpenJobObjectW = Call(not_started)
    assert resources._windows_job_process_ids("not-started") is None
    api.OpenJobObjectW = Call(fail)
    with pytest.raises(OSError):
        resources._windows_job_process_ids("failed")


@pytest.mark.parametrize("virtualenv", [False, True], ids=["python", "venv-launcher"])
def test_real_job_samples_unseen_orphan_and_cleans_after_worker_exit(tmp_path, monkeypatch, virtualenv):
    executable = sys._base_executable
    if virtualenv:
        environment_root = tmp_path / "venv"
        venv.EnvBuilder(system_site_packages=True, with_pip=False).create(environment_root)
        executable = str(environment_root / "Scripts/python.exe")
    name = "Local\\QuantWitness-resource-test-" + uuid.uuid4().hex
    marker = tmp_path / "orphan.pid"
    script = r"""
import json, os, subprocess, sys
from research_pipeline.runtime.project_operator_worker import _bind_windows_descendants_to_worker_lifetime
assert _bind_windows_descendants_to_worker_lifetime()
print(json.dumps({'worker': os.getpid()}), flush=True)
input()
code = "import subprocess,sys; from pathlib import Path; child=subprocess.Popen([sys.executable,'-c','import time; data=bytearray(16*1024*1024); time.sleep(30)']); Path(sys.argv[1]).write_text(str(child.pid))"
subprocess.run([sys.executable, '-c', code, sys.argv[1]], check=True)
print('spawned', flush=True)
input()
"""
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(sys.path)
    environment[resources._WINDOWS_WORKER_JOB_ENV] = name
    process = subprocess.Popen([executable, "-u", "-c", script, str(marker)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=environment)
    observed = {}
    orphan_pid = None
    try:
        ready_line = process.stdout.readline()
        assert ready_line, process.stderr.read()
        ready = json.loads(ready_line)
        worker_pid = ready["worker"]
        if virtualenv:
            assert worker_pid != process.pid
        else:
            assert worker_pid == process.pid
        baseline_rss, baseline_count = resources._project_process_usage(
            process.pid, observed, windows_job_name=name)
        assert baseline_count == len({os.getpid(), process.pid, worker_pid})
        observed.clear()
        process.stdin.write("spawn\n")
        process.stdin.flush()
        assert process.stdout.readline().strip() == "spawned"
        orphan_pid = int(marker.read_text())
        assert psutil.pid_exists(orphan_pid)
        assert psutil.Process(orphan_pid).ppid() not in {process.pid, worker_pid}
        job_pids = set(resources._windows_job_process_ids(name))
        expected_pids = {os.getpid(), process.pid, *job_pids}
        assert {worker_pid, orphan_pid} <= job_pids
        if virtualenv:
            assert len(job_pids) == 3
        else:
            assert len(job_pids) == 2
        # 禁止后代扫描，确保新出现且父进程已经退出的孙进程由Job完整发现。
        monkeypatch.setattr(psutil.Process, "children", lambda *args, **kwargs:
                            pytest.fail("已绑定Job的采样不能枚举全机父子关系"))
        rss, count = resources._project_process_usage(process.pid, observed, windows_job_name=name)
        assert count == len(expected_pids)
        assert orphan_pid in observed and rss > baseline_rss
        sampler = ResourceUsageSampler(tmp_path, interval_seconds=0.05)
        measured = sampler.sample_project_usage(process.pid, {}, (tmp_path,), windows_job_name=name)
        assert measured[1] == count and sampler.max_processes == count
        assert sampler.peak_rss_bytes == measured[0] and sampler.measurement_status == "available"
        # 不经过监督器清理，直接退出真实Worker，验证查询没有留下延长Job生命的句柄。
        process.stdin.write("exit\n")
        process.stdin.flush()
        assert process.wait(timeout=10) == 0
        deadline = time.monotonic() + 5
        while psutil.pid_exists(orphan_pid) and time.monotonic() < deadline:
            time.sleep(0.01)
        assert not psutil.pid_exists(orphan_pid)
        assert resources._windows_job_process_ids(name) is None
        final_rss, final_count = resources._project_process_usage(None, observed, windows_job_name=name)
        assert final_count == 1 and final_rss > 0
        (tmp_path / "observations.json").write_text(json.dumps({
            "launcher_pid": process.pid, "worker_pid": worker_pid, "orphan_pid": orphan_pid,
            "job_pids": sorted(job_pids), "expected_pids": sorted(expected_pids),
            "baseline_count": baseline_count, "sample_count": count,
            "baseline_rss": baseline_rss, "sample_rss": rss,
            "sampler_count": measured[1], "interval_seconds": sampler.interval_seconds,
            "cleanup": "complete", "final_count": final_count,
        }, indent=2), encoding="utf-8")
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)
        for stream in (process.stdin, process.stdout, process.stderr):
            stream.close()
        if orphan_pid is not None and psutil.pid_exists(orphan_pid):
            psutil.Process(orphan_pid).kill()


def test_job_members_survive_one_disappearing_pid_and_keep_known_identity(monkeypatch):
    class Process:
        def __init__(self, pid):
            if pid == 3:
                raise psutil.NoSuchProcess(pid)
            self.pid = pid

        def create_time(self):
            return float(self.pid)

        def memory_info(self):
            return SimpleNamespace(rss=self.pid * 10)

    monkeypatch.setattr(resources.os, "getpid", lambda: 1)
    monkeypatch.setattr(resources.psutil, "Process", Process)
    monkeypatch.setattr(resources, "_windows_job_process_ids", lambda name: (2, 3, 4))
    observed = {5: 5.0, 6: 0.0}
    assert resources._project_process_usage(2, observed, windows_job_name="job") == (120, 4)
    assert observed[4] == 4.0
