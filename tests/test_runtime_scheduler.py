from __future__ import annotations

import pytest

from research_pipeline.runtime import (
    ExecutionMode,
    MemoryGovernor,
    ReadyCandidate,
    ReservationLedger,
    ResourceBudget,
    ResourceCapacity,
    RuntimeAdmissionError,
)
from research_pipeline.runtime.scheduler import available_cpu_slots


def _candidate(name: str, level: int = 0, partition: str | None = None, memory: int = 10) -> ReadyCandidate:
    return ReadyCandidate(level, name, partition, ResourceBudget(memory, 1, 10, 10))


def test_ready_queue_is_stable_independent_of_input_order() -> None:
    candidates = (_candidate("b", 1), _candidate("a", 1, "p2"), _candidate("a", 1, "p1"), _candidate("z", 0))
    ledger = ReservationLedger(ResourceCapacity(100, 2, 100, 2), ExecutionMode.BOUNDED_PARALLEL)
    assert [item.key for item in ledger.select(tuple(reversed(candidates)))] == [item.key for item in ledger.select(candidates)]


def test_resource_ledger_prevents_oversell_and_releases() -> None:
    ledger = ReservationLedger(ResourceCapacity(15, 1, 15, 2), ExecutionMode.BOUNDED_PARALLEL)
    first = _candidate("a", memory=10)
    second = _candidate("b", memory=10)
    ledger.reserve(first)
    with pytest.raises(RuntimeAdmissionError):
        ledger.reserve(second)
    ledger.release(first.key)
    ledger.reserve(second)
    assert ledger.active_keys == (second.key,)


def test_serial_mode_never_selects_more_than_one() -> None:
    ledger = ReservationLedger(ResourceCapacity(100, 4, 100, 4), ExecutionMode.DETERMINISTIC_SERIAL)
    assert len(ledger.select((_candidate("b"), _candidate("a")))) == 1


@pytest.mark.parametrize("operation", ["reserve", "select"])
def test_capacity_error_keeps_node_identity(operation):
    ledger = ReservationLedger(ResourceCapacity(5, 1, 5, 1), ExecutionMode.DETERMINISTIC_SERIAL)
    candidate = _candidate("prices", partition="2026-01")
    with pytest.raises(RuntimeAdmissionError) as caught:
        if operation == "reserve":
            ledger.reserve(candidate)
        else:
            ledger.select((candidate,))
    assert caught.value.failure_payload == {"node_id": "prices", "exceeded": {
        "memory_bytes": {"requested": 10, "capacity": 5},
        "temp_bytes": {"requested": 10, "capacity": 5},
    }}
    assert ledger.active_keys == ()


def test_memory_governor_issues_joint_resource_tokens_without_oversell() -> None:
    governor = MemoryGovernor(
        ResourceCapacity(15, 1, 15, 2),
        ExecutionMode.BOUNDED_PARALLEL,
    )
    first = governor.issue(_candidate("a", memory=10))
    with pytest.raises(RuntimeAdmissionError, match="拒绝超卖"):
        governor.issue(_candidate("b", memory=10))
    governor.release(first)
    second = governor.issue(_candidate("b", memory=10))
    assert governor.active_tokens == (second,)
    with pytest.raises(RuntimeAdmissionError, match="已释放"):
        governor.release(first)


def test_available_cpu_slots_prefers_affinity_and_falls_back(
    monkeypatch,
) -> None:
    import research_pipeline.runtime.scheduler as scheduler

    monkeypatch.setattr(
        scheduler.os,
        "sched_getaffinity",
        lambda _pid: set(range(20)),
        raising=False,
    )
    monkeypatch.setattr(scheduler.os, "cpu_count", lambda: 64)
    assert available_cpu_slots() == 20

    def unavailable(_pid):
        raise OSError("affinity unavailable")

    monkeypatch.setattr(
        scheduler.os,
        "sched_getaffinity",
        unavailable,
        raising=False,
    )
    monkeypatch.setattr(scheduler.os, "cpu_count", lambda: 12)
    assert available_cpu_slots() == 12


def test_zero_scratch_capacity_is_valid() -> None:
    capacity = ResourceCapacity(16 * 1024**3, 20, 0, 20)
    assert capacity.temp_bytes == 0
