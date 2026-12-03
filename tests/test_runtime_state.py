from __future__ import annotations

import pytest

from research_pipeline.runtime import RuntimeEvent, RuntimeProjection, RuntimeStateError, apply_event


def _event(kind: str, payload: dict[str, object], seq: int = 1) -> RuntimeEvent:
    return RuntimeEvent.build(seq, "run-1", kind, payload, previous_hash="", command_id=f"c-{seq}")


def test_retryable_failure_pauses_run_and_terminal_failure_cannot_revive() -> None:
    projection = RuntimeProjection()
    for event in (
        _event("run_status_changed", {"status": "created"}, 1),
        _event("run_status_changed", {"status": "planned"}, 2),
        _event("run_status_changed", {"status": "running"}, 3),
        RuntimeEvent.build(4, "run-1", "node_status_changed", {"status": "pending"}, previous_hash="", command_id="c-4", node_id="n1"),
        RuntimeEvent.build(5, "run-1", "node_status_changed", {"status": "ready"}, previous_hash="", command_id="c-5", node_id="n1"),
        RuntimeEvent.build(6, "run-1", "node_status_changed", {"status": "running"}, previous_hash="", command_id="c-6", node_id="n1"),
        RuntimeEvent.build(7, "run-1", "node_status_changed", {"status": "retryable_failed"}, previous_hash="", command_id="c-7", node_id="n1"),
        _event("run_status_changed", {"status": "paused"}, 8),
    ):
        projection = apply_event(projection, event, validate_chain=False)
    assert projection.run_status == "paused"
    projection = apply_event(projection, _event("run_status_changed", {"status": "failed"}, 9), validate_chain=False)
    with pytest.raises(RuntimeStateError, match="非法"):
        apply_event(projection, _event("run_status_changed", {"status": "running"}, 10), validate_chain=False)


def test_attempt_terminal_state_is_immutable() -> None:
    projection = RuntimeProjection()
    pending = RuntimeEvent.build(1, "run-1", "attempt_status_changed", {"status": "pending"}, previous_hash="", command_id="a1", node_id="n1", attempt_id="a1")
    projection = apply_event(projection, pending, validate_chain=False)
    for seq, status in enumerate(("admitted", "ready", "running", "failed"), 2):
        projection = apply_event(projection, RuntimeEvent.build(seq, "run-1", "attempt_status_changed", {"status": status}, previous_hash="", command_id=f"a{seq}", node_id="n1", attempt_id="a1"), validate_chain=False)
    with pytest.raises(RuntimeStateError, match="非法"):
        apply_event(projection, RuntimeEvent.build(6, "run-1", "attempt_status_changed", {"status": "running"}, previous_hash="", command_id="a6", node_id="n1", attempt_id="a1"), validate_chain=False)
