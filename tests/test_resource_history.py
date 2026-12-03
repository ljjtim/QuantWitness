"""冷热提交、消费者复验与有效前缀保留。"""
from dataclasses import replace
import json
from pathlib import Path

import pytest

from research_pipeline.runtime.errors import RuntimeIntegrityError
from research_pipeline.runtime.resource_governor import ResourceVector
from research_pipeline.runtime.resource_pool import (
    ResourceGovernor, read_resource_governor_state,
)
from test_resource_governor import _config


def _lease(governor, owner="owner", parent=None):
    return governor.acquire(owner_id=owner, vector=ResourceVector(10, 1, 10, 1),
                            timeout_seconds=1, parent_lease_id=parent)


def test_heartbeat_and_acquire_never_open_cold_history(tmp_path, monkeypatch):
    governor = ResourceGovernor(_config(tmp_path / "state"))
    ended = _lease(governor)
    governor.release(ended)
    active = _lease(governor)
    before = {path.name: path.read_bytes() for path in governor.config.state_dir.glob("*.jsonl")}
    original = Path.open

    def hot_only(path, *args, **kwargs):
        if path.suffix == ".jsonl":
            pytest.fail("热操作不得打开冷日志")
        return original(path, *args, **kwargs)

    with monkeypatch.context() as scope:
        scope.setattr(Path, "open", hot_only)
        reopened = ResourceGovernor(governor.config)
        reopened.heartbeat(active)
        assert reopened.reap_stale() == ()
        extra = _lease(reopened, "second")
    assert before == {path.name: path.read_bytes() for path in governor.config.state_dir.glob("*.jsonl")}
    state = governor._read_state()
    assert "observations" not in state
    assert set(state["leases"]) == {active.lease_id, extra.lease_id}
    assert state["history"]["records"] == 1


def test_release_commits_children_and_history_with_one_hot_replace(tmp_path, monkeypatch):
    governor = ResourceGovernor(_config(tmp_path / "state"))
    first = _lease(governor)
    governor.release(first)
    prefix = governor._history_path().read_bytes()
    parent = governor.acquire(owner_id="parent", vector=ResourceVector(40, 2, 40, 3), timeout_seconds=1)
    child = _lease(governor, "child", parent.lease_id)
    hot_before = governor._state_path.read_bytes()
    original = Path.replace

    def interrupted(path, target):
        if target == governor._state_path:
            raise OSError("热提交中断")
        return original(path, target)

    with monkeypatch.context() as scope:
        scope.setattr(Path, "replace", interrupted)
        with pytest.raises(OSError, match="热提交中断"):
            governor.release(parent)
    assert governor._state_path.read_bytes() == hot_before
    assert governor._history_path().read_bytes().startswith(prefix)
    assert {item["lease_id"] for item in governor.snapshot()["leases"] if item["status"] == "active"} == {parent.lease_id, child.lease_id}
    assert governor.release(parent)
    records = governor._read_history(governor._read_state())
    assert len(records) == 3
    assert governor._history_path().read_bytes().startswith(prefix)
    assert not governor._read_state()["leases"]
    assert not governor.release(child)
    assert not governor.release(parent)
    with pytest.raises(RuntimeIntegrityError, match="释放身份"):
        governor.release(replace(parent, owner_id="wrong-owner"))


def test_partial_cold_append_preserves_committed_prefix(tmp_path, monkeypatch):
    governor = ResourceGovernor(_config(tmp_path / "state"))
    first = _lease(governor, "first")
    governor.release(first)
    second = _lease(governor, "second")
    path = governor._history_path()
    prefix = path.read_bytes()
    hot_before = governor._state_path.read_bytes()
    original = Path.open

    class InterruptedWriter:
        def __init__(self, handle):
            self.handle = handle

        def __getattr__(self, name):
            return getattr(self.handle, name)

        def __enter__(self):
            self.handle.__enter__()
            return self

        def __exit__(self, *args):
            return self.handle.__exit__(*args)

        def write(self, data):
            self.handle.write(data[:len(data) // 2])
            self.handle.flush()
            raise OSError("冷追加中断")

    def interrupt(candidate, mode="r", *args, **kwargs):
        handle = original(candidate, mode, *args, **kwargs)
        return InterruptedWriter(handle) if candidate == path and mode == "r+b" else handle

    with monkeypatch.context() as scope:
        scope.setattr(Path, "open", interrupt)
        with pytest.raises(OSError, match="冷追加中断"):
            governor.release(second)
    assert governor._state_path.read_bytes() == hot_before
    assert path.read_bytes().startswith(prefix)
    assert len(path.read_bytes()) > len(prefix)
    assert [item["owner_id"] for item in governor._read_history(governor._read_state())] == ["first"]
    governor.release(second)
    assert path.read_bytes().startswith(prefix)
    records = governor._read_history(governor._read_state())
    assert [item["owner_id"] for item in records] == ["first", "second"]
    committed = path.read_bytes()
    governor.release(second)
    assert path.read_bytes() == committed


def test_cold_fsync_precedes_atomic_hot_commit(tmp_path, monkeypatch):
    import research_pipeline.runtime.resource_governor as module
    governor = ResourceGovernor(_config(tmp_path / "state"))
    lease = _lease(governor)
    events = []
    fsync, replace_path = module.os.fsync, Path.replace

    def sync(fd):
        events.append("fsync")
        return fsync(fd)

    def commit(path, target):
        events.append("replace")
        return replace_path(path, target)

    monkeypatch.setattr(module.os, "fsync", sync)
    monkeypatch.setattr(Path, "replace", commit)
    governor.release(lease)
    assert events == ["fsync", "fsync", "replace"]


def test_truncated_committed_history_fails_at_consumer(tmp_path):
    governor = ResourceGovernor(_config(tmp_path / "state"))
    ended = _lease(governor)
    governor.release(ended)
    active = _lease(governor)
    path = governor._history_path()
    path.write_bytes(path.read_bytes()[:-1])
    governor.heartbeat(active)
    with pytest.raises(RuntimeIntegrityError, match="冷历史"):
        governor.snapshot()
    with pytest.raises(RuntimeIntegrityError, match="冷历史"):
        read_resource_governor_state(governor.config)
    with pytest.raises(RuntimeIntegrityError, match="截断"):
        governor.release(active)


def test_old_state_is_rejected_without_changing_its_bytes(tmp_path):
    governor = ResourceGovernor(_config(tmp_path / "state"))
    state = governor._read_state()
    state["contract_version"] = "research-resource-governor-v3"
    state["history"] = {"leases": state["history"], "observations": {"bytes": 0, "records": 0}}
    before = json.dumps(state).encode("utf-8")
    governor._state_path.write_bytes(before)
    with pytest.raises(RuntimeIntegrityError, match="新的仓库外 state dir"):
        ResourceGovernor(governor.config)
    assert governor._state_path.read_bytes() == before
    assert not list(governor.config.state_dir.glob("*.jsonl"))


def test_read_projection_keeps_full_lease_history_without_writes(tmp_path):
    governor = ResourceGovernor(_config(tmp_path / "state"))
    ended = _lease(governor)
    governor.release(ended)
    active = _lease(governor)
    before = {path.name: path.read_bytes() for path in governor.config.state_dir.iterdir()}
    projection = read_resource_governor_state(governor.config)
    assert {item["lease_id"] for item in projection["leases"]} == {ended.lease_id, active.lease_id}
    assert before == {path.name: path.read_bytes() for path in governor.config.state_dir.iterdir()}
