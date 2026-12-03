"""持久 holdout 系列的生产账本和历史暴露封存。"""
import json
from pathlib import Path

import pytest

from research_pipeline.research.validation.holdout_series import HoldoutSeries
from test_holdout_series import declaration, make_plan, open_plan


@pytest.mark.parametrize("status", ["committed", "consumed_failed", None])
def test_real_file_producer_evidence_survives_live_directory_removal(tmp_path, status):
    series = HoldoutSeries(declaration(tmp_path / "series"))
    plan, frozen = make_plan(series)
    prior, opened = open_plan(series, plan, frozen)
    if status is not None:
        series.finish(prior, opened_hash=opened["opened_hash"], status=status,
            result_hash="prior-result", reason="计算失败" if status == "consumed_failed" else None)
    next_plan, history = make_plan(series, variant="b", start="2024-03-01", end="2024-03-31")
    current, current_opened = open_plan(series, next_plan, history)
    series.finish(current, opened_hash=current_opened["opened_hash"],
        status="committed", result_hash="current-result")
    sealed = {name: json.loads((current.root / f"{name}.json").read_text(encoding="utf-8"))
        for name in ("plan", "prepared", "opened", "terminal", "series")}
    assert sealed["terminal"]["opened_hash"] == sealed["opened"]["opened_hash"]
    assert sealed["terminal"]["status"] == "committed"
    assert sealed["series"]["declaration"] == series.declaration
    recorded, = sealed["series"]["opening_ledgers"]
    assert recorded["ledger_ref"] == str(prior.root)
    assert recorded["ledger"]["opened"]["opened_hash"] == opened["opened_hash"]
    if status is None:
        assert recorded["ledger"]["terminal"] is None
    else:
        assert recorded["ledger"]["terminal"]["status"] == status
    Path(series.declaration["root"]).rename(tmp_path / "archived-series")
    assert sealed["plan"]["freeze_payload"]["exposed_intervals"]
    assert recorded["ledger"]["plan"]["holdout_identity_hash"] == plan.holdout_identity_hash
