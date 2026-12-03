from __future__ import annotations

import json

import pytest

from research_pipeline.runtime import EventStore, RuntimeIntegrityError, RuntimeStateError


def test_event_store_replays_and_deduplicates_commands(tmp_path) -> None:
    store = EventStore(tmp_path / "run")
    first = store.append("run-1", "run_status_changed", {"status": "created"}, command_id="create")
    same = store.append("run-1", "run_status_changed", {"status": "created"}, command_id="create")
    store.append("run-1", "run_status_changed", {"status": "planned"}, command_id="plan")
    assert first.event_hash == same.event_hash
    assert store.replay().run_status == "planned"
    assert len(store.read_events()) == 2


def test_event_store_rejects_tamper_and_truncated_tail(tmp_path) -> None:
    store = EventStore(tmp_path / "run")
    store.append("run-1", "run_status_changed", {"status": "created"}, command_id="create")
    path = store.events_path
    payload = json.loads(path.read_text(encoding="utf-8").splitlines()[0])
    payload["payload"]["status"] = "succeeded"
    path.write_text(json.dumps(payload) + "\n", encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError):
        store.replay()
    path.write_text('{"bad":', encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="截断"):
        store.replay()


def test_event_store_rejects_illegal_transition_before_append(tmp_path) -> None:
    store = EventStore(tmp_path / "run")
    store.append("run-1", "run_status_changed", {"status": "created"}, command_id="create")
    with pytest.raises(RuntimeStateError):
        store.append("run-1", "run_status_changed", {"status": "succeeded"}, command_id="bad")
    assert len(store.read_events()) == 1
