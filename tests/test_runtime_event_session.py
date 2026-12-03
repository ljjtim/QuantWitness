"""受控事件会话的增量等价、持久化和恢复边界。"""
from dataclasses import replace
import json

import pytest

from research_pipeline.runtime import EventStore, RuntimeEvent, RuntimeIntegrityError, RuntimeStateError
from research_pipeline.runtime import store as store_module


def test_writer_session_reuses_history_and_exposes_isolated_snapshots(tmp_path, monkeypatch):
    store = EventStore(tmp_path)
    original = store._read_events
    reads = []
    def read():
        reads.append(1)
        return original()
    monkeypatch.setattr(store, "_read_events", read)
    with store.writer_session():
        for index in range(80):
            payload = {"nested": [index]}
            event = store.append("run", "diagnostic", payload, command_id=str(index), node_id="n")
            payload["nested"].append(-1)
            event.payload["nested"].append(-2)
            snapshot = store.replay()
            rebuilt = EventStore(tmp_path).replay()
            assert snapshot == rebuilt
            assert store.event_count == index + 1
            assert len(store.events_for_node("n")) == index + 1
            snapshot.node_statuses["other"] = "succeeded"
            assert "other" not in store.replay().node_statuses
        events = store.read_events()
        events[0].payload["nested"].append(-3)
        same = store.append("run", "diagnostic", {"nested": [0]}, command_id="0", node_id="n")
        assert same.payload == {"nested": [0]}
        assert store.event_count == 80
    assert len(reads) == 1
    assert not store.lock_path.exists()
    assert len(store.read_events()) == 80
    assert len(reads) == 2


def test_session_keeps_single_writer_and_rechecks_after_exit(tmp_path):
    store = EventStore(tmp_path)
    with store.writer_session():
        store.append("run", "diagnostic", {}, command_id="one")
        token = store.lock_path.read_bytes()
        with pytest.raises(RuntimeStateError, match="活动写者"):
            EventStore(tmp_path).append("run", "diagnostic", {}, command_id="other")
        with pytest.raises(RuntimeStateError, match="嵌套"):
            with store.writer_session():
                pass
        store.append("run", "diagnostic", {}, command_id="two")
        assert store.lock_path.read_bytes() == token
    payload = json.loads(store.events_path.read_text(encoding="utf-8").splitlines()[0])
    payload["payload"] = {"changed": True}
    store.events_path.write_text(json.dumps(payload) + "\n", encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError):
        with store.writer_session():
            pass
    assert not store.lock_path.exists()
    store.events_path.write_text('{"bad":', encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="截断"):
        store.replay()


def test_session_rejects_conflicting_commands_and_invalid_chain(tmp_path):
    store = EventStore(tmp_path)
    with store.writer_session():
        first = store.append("run", "diagnostic", {"x": 1}, command_id="one")
        for run, payload in (("other", {"x": 1}), ("run", {"x": 2})):
            with pytest.raises(RuntimeStateError, match="不同事件"):
                store.append(run, "diagnostic", payload, command_id="one")
        with pytest.raises(RuntimeStateError, match="其他 run"):
            store.append("other", "diagnostic", {}, command_id="two")
        with pytest.raises(RuntimeStateError, match="非法"):
            store.append("run", "run_status_changed", {"status": "succeeded"}, command_id="two")
        assert store.event_count == 1
    bad = RuntimeEvent.build(2, "run", "diagnostic", {}, previous_hash="wrong", command_id="two")
    with store.events_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(bad.to_dict()) + "\n")
    assert first.seq == 1
    with pytest.raises(RuntimeIntegrityError, match="不连续"):
        with store.writer_session():
            pass


def test_before_append_failure_leaves_session_unchanged(tmp_path):
    store = EventStore(tmp_path)
    def fail(_event):
        raise OSError("写入前中断")
    with store.writer_session():
        with pytest.raises(OSError, match="写入前"):
            store.append("run", "diagnostic", {}, command_id="one", before_append=fail)
        assert store.event_count == 0
        assert not store.events_path.exists()
        assert store.append("run", "diagnostic", {}, command_id="one").seq == 1


def test_writer_keeps_single_log_handle(tmp_path, monkeypatch):
    store = EventStore(tmp_path)
    from pathlib import Path

    original = Path.open
    writes = []

    def open_path(path, mode="r", *args, **kwargs):
        handle = original(path, mode, *args, **kwargs)
        if path == store.events_path and mode == "a":
            writes.append(handle)
        return handle

    monkeypatch.setattr(Path, "open", open_path)
    with store.writer_session():
        assert store.append("run", "diagnostic", {}, command_id="one").seq == 1
        assert store.append("run", "diagnostic", {}, command_id="two").seq == 2
        assert len(writes) == 1
        assert not writes[0].closed
    assert writes[0].closed
    assert EventStore(tmp_path).replay().last_seq == 2


def test_writer_does_not_serialize_projection(tmp_path, monkeypatch):
    from research_pipeline.runtime.state import RuntimeProjection

    serialized_commands = []
    original = RuntimeProjection.to_dict
    def serialize(projection):
        serialized_commands.append(len(projection.command_ids))
        return original(projection)
    monkeypatch.setattr(RuntimeProjection, "to_dict", serialize)
    store = EventStore(tmp_path)
    with store.writer_session():
        for index in range(80):
            store.append("run", "diagnostic", {}, command_id=str(index))
        assert serialized_commands == []
        assert EventStore(tmp_path).replay() == store.replay()
    assert serialized_commands == []
    assert not (tmp_path / "projection.json").exists()


def test_interrupted_session_recovers_new_events_with_stale_projection(tmp_path):
    store = EventStore(tmp_path)
    store.append("run", "diagnostic", {}, command_id="one")
    stale_path = tmp_path / "projection.json"
    stale_path.write_bytes(b'{"last_seq":0}')
    with pytest.raises(RuntimeError, match="会话中断"):
        with store.writer_session():
            store.append("run", "diagnostic", {}, command_id="two")
            store.append("run", "diagnostic", {}, command_id="three")
            raise RuntimeError("会话中断")
    assert stale_path.read_bytes() == b'{"last_seq":0}'
    assert not store.lock_path.exists()
    reopened = EventStore(tmp_path)
    assert reopened.replay().command_ids == frozenset({"one", "two", "three"})
    assert reopened.append("run", "diagnostic", {}, command_id="two").seq == 2
    with pytest.raises(RuntimeStateError, match="不同事件"):
        reopened.append("run", "diagnostic", {"changed": True}, command_id="two")
    assert reopened.append("run", "diagnostic", {}, command_id="four").seq == 4


def test_log_sync_failure_discards_memory_and_replays_durable_event(tmp_path, monkeypatch):
    monkeypatch.setenv("QUANTWITNESS_STRICT_AUDIT", "1")
    store = EventStore(tmp_path)
    original = store_module.os.fsync
    with store.writer_session():
        with monkeypatch.context() as patch:
            def sync_then_fail(fd):
                original(fd)
                raise OSError("日志同步后中断")
            patch.setattr(store_module.os, "fsync", sync_then_fail)
            with pytest.raises(OSError, match="日志同步后"):
                store.append("run", "diagnostic", {"value": 1}, command_id="one")
        assert store._session is None
        assert store.append("run", "diagnostic", {"value": 1}, command_id="one").seq == 1
        assert store.append("run", "diagnostic", {}, command_id="two").seq == 2
    assert [event.command_id for event in EventStore(tmp_path).read_events()] == ["one", "two"]


def test_each_event_is_synced_before_return(tmp_path, monkeypatch):
    monkeypatch.setenv("QUANTWITNESS_STRICT_AUDIT", "1")
    calls = []
    original = store_module.os.fsync
    def sync(fd):
        calls.append(fd)
        original(fd)
    monkeypatch.setattr(store_module.os, "fsync", sync)
    store = EventStore(tmp_path)
    with store.writer_session():
        assert len(calls) == 1
        for index in range(4):
            store.append("run", "diagnostic", {}, command_id=str(index))
            assert len(calls) == index + 2
    assert not store.lock_path.exists()


def test_normal_events_flush_and_sync_at_boundaries(tmp_path, monkeypatch):
    monkeypatch.delenv("QUANTWITNESS_STRICT_AUDIT", raising=False)
    calls = []
    original = store_module.os.fsync

    def sync(fd):
        calls.append(fd)
        original(fd)

    monkeypatch.setattr(store_module.os, "fsync", sync)
    store = EventStore(tmp_path)
    with store.writer_session():
        assert len(calls) == 1
        for status in ("created", "planned", "running"):
            store.append(
                "run", "run_status_changed", {"status": status}, command_id=f"run:{status}"
            )
        assert len(calls) == 1
        store.append("run", "diagnostic", {}, command_id="one")
        assert len(calls) == 1
        assert EventStore(tmp_path).replay().last_seq == 4
        store.append("run", "checkpoint_committed", {}, command_id="two")
        assert len(calls) == 2
        store.append("run", "diagnostic", {}, command_id="three")
        assert len(calls) == 2
        store.append("run", "run_status_changed", {"status": "succeeded"}, command_id="done")
        assert len(calls) == 3
        store.append("run", "diagnostic", {}, command_id="four")
        assert len(calls) == 3
    assert len(calls) == 4
    assert EventStore(tmp_path).replay().last_seq == 8


def test_runtime_uses_one_event_read_and_resume_rebuilds(tmp_path, monkeypatch):
    from test_runtime_remediation_integration import _arguments
    from test_runtime_operator_dag import _execute_with_actions, _service
    args = _arguments(tmp_path)
    reads = []
    original = EventStore._read_events
    def read(store):
        if store.root == tmp_path.resolve():
            reads.append(store.root)
        return original(store)
    monkeypatch.setattr(EventStore, "_read_events", read)
    service = _service()
    terminal = []
    result = _execute_with_actions(service, **args, projection_sink=terminal.append)
    assert result["status"] == "succeeded"
    assert terminal[0].chain_head == result["event_chain_head"]
    assert terminal[0].run_status == "succeeded"
    assert len(reads) == 1
    assert not (tmp_path / ".writer.lock").exists()
    args["dag"] = replace(args["dag"])
    resumed = _execute_with_actions(service, **args, resume=True, projection_sink=terminal.append)
    assert resumed["status"] == "succeeded"
    assert len(reads) == 2
    assert terminal[0] == terminal[1]
    assert set(resumed["reused_nodes"]) == {node.node_id for node in args["dag"].nodes}


@pytest.mark.parametrize("workers", [0, 2])
def test_runtime_rejects_invalid_serial_workers_before_creating_owner(tmp_path, workers):
    from research_pipeline.runtime import ExecutionMode, RuntimeAdmissionError
    from test_runtime_operator_dag import _multi_output_dag, _service
    root = tmp_path / "not-created"
    with pytest.raises(RuntimeAdmissionError):
        _service().execute(dag=_multi_output_dag(), environment=None, run_root=root,
                           project_id="fixture", root_seed=7,
                           fixed_clock="2026-10-18T00:00:00+00:00",
                           mode=ExecutionMode.DETERMINISTIC_SERIAL, workers=workers)
    assert not root.exists()


@pytest.mark.parametrize("held_session", [False, True])
def test_before_append_reentry_is_rejected_without_changing_log(tmp_path, held_session):
    from contextlib import nullcontext
    store = EventStore(tmp_path)
    def append_diagnostic(_event):
        store.append("run", "diagnostic", {}, command_id="nested")
    with store.writer_session() if held_session else nullcontext():
        with pytest.raises(RuntimeStateError, match="重入"):
            store.append("run", "diagnostic", {}, command_id="outer", before_append=append_diagnostic)
        assert store.event_count == 0
        assert store.append("run", "diagnostic", {}, command_id="after").seq == 1
    assert [event.command_id for event in store.read_events()] == ["after"]
    assert EventStore(tmp_path).replay().last_seq == 1
