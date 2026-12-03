"""Windows旧父PID链不属于新Worker；合法多层和存活孤儿继续计量。"""
from types import SimpleNamespace

import psutil
import pytest

from research_pipeline.platform import process_resources as resources


class Process:
    def __init__(self, pid, born, rss, children=()):
        self.pid, self.born, self.rss = pid, born, rss
        self.direct = list(children)

    def create_time(self):
        return self.born

    def children(self, recursive=False):
        if not recursive:
            return self.direct
        result = []
        pending = list(self.direct)
        while pending:
            item = pending.pop()
            result.append(item)
            for child in item.direct:
                child.parent_pid = item.pid
            pending.extend(item.direct)
        return result

    def ppid(self):
        return self.parent_pid

    def memory_info(self):
        return SimpleNamespace(rss=self.rss)


def install(monkeypatch, processes):
    by_pid = {p.pid: p for p in processes}
    parent_by_pid = {}
    pending = list(processes)
    seen = set()
    while pending:
        parent = pending.pop()
        if id(parent) in seen:
            continue
        seen.add(id(parent))
        for child in parent.direct:
            parent_by_pid[child.pid] = parent.pid
            by_pid.setdefault(child.pid, child)
            pending.append(child)
    monkeypatch.setattr(resources.psutil, '_ppid_map', lambda: parent_by_pid)

    def lookup(pid):
        if pid not in by_pid:
            raise psutil.NoSuchProcess(pid)
        return by_pid[pid]

    monkeypatch.setattr(resources.os, 'getpid', lambda: 1)
    monkeypatch.setattr(resources.psutil, 'Process', lookup)
    return by_pid


def test_old_ppid_chain_is_excluded_but_legal_multilevel_counted(monkeypatch):
    old_unrelated = Process(4, 15, 1000)
    legal = Process(5, 25, 5)
    reused_parent = Process(3, 20, 20, [old_unrelated, legal])
    worker = Process(2, 10, 30, [reused_parent])
    install(monkeypatch, [Process(1, 1, 80), worker, reused_parent, old_unrelated, legal])
    observed = {}
    assert resources._project_process_usage(2, observed) == (135, 4)
    assert observed == {3: 20, 5: 25}


def test_observed_live_orphan_is_retained_and_reused_nonchild_is_excluded(monkeypatch):
    orphan = Process(3, 12, 5)
    reused = Process(4, 40, 1000)
    install(monkeypatch, [Process(1, 1, 80), Process(2, 10, 30), orphan, reused])
    observed = {3: 12, 4: 11}
    assert resources._project_process_usage(2, observed) == (115, 3)
    assert observed[4] == 11


def test_valid_new_child_reusing_observed_pid_gets_new_identity(monkeypatch):
    child = Process(3, 30, 5)
    install(monkeypatch, [Process(1, 1, 80), Process(2, 20, 30, [child]), child])
    observed = {3: 12}
    assert resources._project_process_usage(2, observed) == (115, 3)
    assert observed == {3: 30}


def test_reused_parent_instance_does_not_expand_unrelated_tree(monkeypatch):
    stale = Process(3, 12, 5, [Process(4, 15, 1000)])
    worker = Process(2, 10, 30, [stale])
    install(monkeypatch, [Process(1, 1, 80), worker, Process(3, 30, 20)])
    assert [p.pid for p in resources._owned_process_descendants(worker)] == [3]


def test_cleanup_does_not_terminate_old_unrelated_ppid_descendant(monkeypatch):
    unrelated = Process(4, 15, 1000)
    child = Process(3, 20, 20, [unrelated])
    worker = Process(2, 10, 30, [child])
    install(monkeypatch, [Process(1, 1, 80), worker, child, unrelated])
    terminated = []
    for process in (worker, child, unrelated):
        process.terminate = lambda pid=process.pid: terminated.append(pid)
    monkeypatch.setattr(resources.psutil, 'wait_procs', lambda targets, timeout: (targets, []))
    handle = SimpleNamespace(pid=2, wait=lambda timeout: 0, poll=lambda: 0)
    assert resources._terminate_process_tree(handle) == 'complete'
    assert set(terminated) == {2, 3}


def test_one_tree_enumeration_keeps_birth_checks_for_every_edge(monkeypatch):
    leaf = Process(4, 30, 5)
    middle = Process(3, 20, 10, [leaf])
    root = Process(2, 10, 30, [middle])
    install(monkeypatch, [root, middle, leaf])
    scans = []
    original = resources.psutil._ppid_map
    def observed():
        scans.append(True)
        return original()
    monkeypatch.setattr(resources.psutil, '_ppid_map', observed)
    assert {item.pid for item in resources._owned_process_descendants(root)} == {3, 4}
    assert scans == [True]
