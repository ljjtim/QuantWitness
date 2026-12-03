from __future__ import annotations

from datetime import datetime, timezone

import pytest

from research_pipeline.research.validation import ValidationError, build_search_manifest


def _manifest(candidates=None, *, max_trials: int = 3):
    return build_search_manifest(search_id="search", candidates=candidates or [{"window": 5}, {"window": 10}, {"window": 20}], method="grid", max_trials=max_trials, max_parallel=1, stopping_condition="all_declared_terminal", objective="rank_ic", direction="maximize", frozen_at=datetime(2024, 1, 1, tzinfo=timezone.utc))


def test_search_identity_ignores_declaration_order_but_binds_full_universe() -> None:
    first = _manifest()
    second = _manifest([{"window": 20}, {"window": 5}, {"window": 10}])
    assert first.manifest_hash == second.manifest_hash
    assert [item.candidate_id for item in first.candidates] == [item.candidate_id for item in second.candidates]


def test_duplicate_late_or_over_budget_search_is_rejected() -> None:
    with pytest.raises(ValidationError, match="重复"):
        _manifest([{"window": 5}, {"window": 5}], max_trials=2)
    with pytest.raises(ValidationError, match="max_trials"):
        _manifest(max_trials=2)
    with pytest.raises(ValidationError, match="读取 test"):
        build_search_manifest(search_id="late", candidates=[{"a": 1}, {"a": 2}], method="grid", max_trials=2, max_parallel=1, stopping_condition="done", objective="score", direction="maximize", frozen_at=datetime.now(timezone.utc), stage="post_test")
    with pytest.raises(ValidationError, match="max_parallel"):
        build_search_manifest(search_id="parallel", candidates=[{"a": 1}, {"a": 2}], method="grid", max_trials=2, max_parallel=3, stopping_condition="done", objective="score", direction="maximize", frozen_at=datetime.now(timezone.utc))


@pytest.mark.parametrize("max_parallel", [1, 2])
def test_declared_parallel_budget_is_frozen(max_parallel):
    manifest = build_search_manifest(
        search_id="parallel", candidates=[{"a": 1}, {"a": 2}], method="grid",
        max_trials=2, max_parallel=max_parallel, stopping_condition="done",
        objective="score", direction="maximize",
        frozen_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
    )
    assert manifest.max_parallel == max_parallel


@pytest.mark.parametrize("budget", [0, -1, True, 1.5])
def test_invalid_parallel_budget_is_rejected(budget):
    with pytest.raises(ValidationError, match="max_parallel"):
        build_search_manifest(
            search_id="parallel", candidates=[{"a": 1}], method="grid",
            max_trials=1, max_parallel=budget, stopping_condition="done",
            objective="score", direction="maximize",
            frozen_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
        )
