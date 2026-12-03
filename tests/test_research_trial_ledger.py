from __future__ import annotations

from datetime import datetime, timezone

import pytest

from research_pipeline.research.validation import TrialLedger, ValidationError, build_search_manifest


def _manifest():
    return build_search_manifest(search_id="search", candidates=[{"x": 1}, {"x": 2}, {"x": 3}], method="grid", max_trials=3, max_parallel=1, stopping_condition="all_terminal", objective="score", direction="maximize", frozen_at=datetime(2024, 1, 1, tzinfo=timezone.utc))


def test_ledger_preserves_failed_and_pruned_trials_and_selects_validation_only() -> None:
    manifest = _manifest()
    ledger = TrialLedger(manifest)
    first, second, third = [item.candidate_id for item in manifest.candidates]
    ledger.start(first)
    ledger.complete(first, validation_metric=0.2)
    ledger.fail(second, reason_code="model_failed")
    ledger.start(third)
    ledger.prune(third, reason_code="budget_pruned")
    assert ledger.select_winner() == first
    assert ledger.states == {first: "completed", second: "failed", third: "pruned"}
    ledger.record_final_evaluation(first, stage="test", metric_value=-99.0)
    assert ledger.select_winner() == first
    with pytest.raises(ValidationError, match="只能读取一次"):
        ledger.record_final_evaluation(first, stage="test", metric_value=99.0)


def test_unknown_candidate_and_incomplete_ledger_fail_closed() -> None:
    ledger = TrialLedger(_manifest())
    with pytest.raises(ValidationError, match="事后扩参"):
        ledger.start("late_candidate")
    with pytest.raises(ValidationError, match="非终态"):
        ledger.require_terminal()


def test_execution_order_does_not_change_winner() -> None:
    manifest = _manifest()
    scores = dict(zip([item.candidate_id for item in manifest.candidates], [0.2, 0.1, 0.3], strict=True))
    winners = []
    for order in (list(scores), list(reversed(scores))):
        ledger = TrialLedger(manifest)
        for candidate_id in order:
            ledger.start(candidate_id)
            ledger.complete(candidate_id, validation_metric=scores[candidate_id])
        winners.append(ledger.select_winner())
    assert winners[0] == winners[1]
