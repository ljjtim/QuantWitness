"""DAG后代归属、资源门禁与后台采样共用真实周期读数。"""
from contextvars import copy_context
from types import SimpleNamespace
import threading

import pytest

from research_pipeline.runtime import dag_parallel
from research_pipeline.runtime.contracts import ResourceBudget


def fixture(tmp_path, monkeypatch):
    clock = SimpleNamespace(now=10.)
    counts = {"tree": 0, "disk": 0}
    processes = {}
    class Process:
        def __init__(self, pid, birth=1., rss=10):
            self.pid, self.birth, self.rss = pid, birth, rss
            self.alive = True
        def create_time(self):
            return self.birth
        def is_running(self):
            return self.alive and processes.get(self.pid) is self
        def memory_info(self):
            return SimpleNamespace(rss=self.rss)
    root, child = Process(1), Process(2)
    processes.update({1: root, 2: child})
    children = [child]
    disk = SimpleNamespace(size=7)
    def descendants(_):
        counts["tree"] += 1
        return list(children)
    def scratch(roots):
        counts["disk"] += 1
        return dict.fromkeys(roots, disk.size)
    monkeypatch.setattr(dag_parallel, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(dag_parallel.psutil, "Process", lambda pid: processes[pid])
    monkeypatch.setattr(dag_parallel, "_owned_process_descendants", descendants)
    monkeypatch.setattr(dag_parallel, "_measure_scratch_scopes", scratch)
    sampler = dag_parallel.DagUsageSampler(tmp_path)
    sampler.bind(1)
    return sampler, clock, counts, root, child, disk, processes, Process


def test_dag_poll_and_background_share_one_process_snapshot(tmp_path, monkeypatch):
    sampler, clock, counts, root, child, disk, _, _ = fixture(tmp_path, monkeypatch)
    context = SimpleNamespace(resource_governor=None, resource_lease=None,
        effective_resource_budget=ResourceBudget(100, 1, 100, 0), process_slots=3,
        attempt_deadline_monotonic=None)
    running = dag_parallel._Running(SimpleNamespace(sampler=sampler, node_context=context),
        SimpleNamespace(pid=1, is_alive=lambda: True), SimpleNamespace(poll=lambda: False), ())
    barrier = threading.Barrier(8)
    def sample():
        barrier.wait()
        sampler._sample()
    threads = [threading.Thread(target=sample) for _ in range(7)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for _ in range(20):
        assert running.poll(copy_context()) is None
    for thread in threads:
        thread.join(2)
        assert not thread.is_alive()
    assert counts == {"tree": 1, "disk": 1}
    assert running.descendants == {(2, 1.): child}
    assert (sampler.peak_rss_bytes, sampler.max_processes) == (20, 2)
    clock.now += .051
    running.poll(copy_context())
    assert counts == {"tree": 2, "disk": 1}
    disk.size = 1000
    sampler._sample(force_scratch=True)
    assert counts == {"tree": 2, "disk": 2}
    assert sampler.peak_scratch_bytes == 1000


@pytest.mark.parametrize("dimension", ["memory", "processes", "scratch"])
def test_dag_cadence_does_not_hide_resource_overrun(tmp_path, monkeypatch, dimension):
    sampler, clock, counts, root, child, disk, _, _ = fixture(tmp_path, monkeypatch)
    context = SimpleNamespace(resource_governor=None, resource_lease=None,
        effective_resource_budget=ResourceBudget(100, 1, 100, 0), process_slots=1 if dimension == "processes" else 3,
        attempt_deadline_monotonic=None)
    running = dag_parallel._Running(SimpleNamespace(sampler=sampler, node_context=context),
        SimpleNamespace(pid=1, is_alive=lambda: True), SimpleNamespace(poll=lambda: False), ())
    stopped = []
    monkeypatch.setattr(running, "stop", lambda: stopped.append(True))
    if dimension == "memory":
        root.rss = 1000
    elif dimension == "scratch":
        disk.size = 1000
    clock.now += 1.01
    assert running.poll(copy_context()) is None
    assert running.outcome[2] == "resource_exceeded"
    assert stopped == [True]
    assert sampler.peak_rss_bytes == (1010 if dimension == "memory" else 20)


def test_dag_new_birth_and_exit_refresh_before_cadence_and_keep_orphans(tmp_path, monkeypatch):
    sampler, clock, counts, root, child, _, processes, Process = fixture(tmp_path, monkeypatch)
    replacement = Process(1, birth=2.)
    processes[1] = replacement
    sampler.bind(1)
    assert counts["tree"] == 2
    replacement.alive = False
    child.rss = 1000
    sampler._sample()
    assert sampler.peak_rss_bytes == 1000
    assert sampler._process_exited
    sampler._sample(force_process=True, force_scratch=True)
    assert counts["disk"] == 2
