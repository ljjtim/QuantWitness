"""策略直接PIT输入和逐证券结果格式的合同。"""
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from research_pipeline.data_plane import build_adjustment_factor_snapshot
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.runtime.adapters.minute_strategy_pit import strategy_snapshot_context
from research_pipeline.results.contracts import ResultSpec, ResultTableSpec
from research_pipeline.results.errors import ResultContractError

TZ = ZoneInfo("Asia/Shanghai")


def member(code="000001.XSHE", factor="1"):
    snapshot = build_adjustment_factor_snapshot(instrument_id=code, asset_class="cn_stock",
        as_of=datetime(2024, 1, 3, tzinfo=TZ),
        applicable_start=datetime(2024, 1, 2, 9, 30, tzinfo=TZ),
        applicable_end=datetime(2024, 1, 2, 15, tzinfo=TZ),
        initial_factor_date=date(2023, 12, 29), initial_factor=Decimal(factor),
        source_revision_hash="a" * 64, corporate_actions=(), effective_times={}, previous_closes={})
    return {"contract_version": "runtime-minute-adjustment-snapshot-v1", "snapshot": snapshot.to_dict(),
        "included_actions": [], "candidate_actions": [], "financial_corporate_actions": [],
        "effective_times": {}, "previous_closes": {},
        "corporate_action_snapshot_hash": typed_canonical_hash([])}


def test_strategy_snapshot_context_keeps_each_factor():
    members = {code: member(code, factor) for code, factor in (("000001.XSHE", "1"), ("600000.XSHG", "2"))}
    result = strategy_snapshot_context({"contract_version": "runtime-minute-adjustment-snapshot-v2", "snapshots": members}, source_bars_hash="b" * 64)
    assert set(result["adjustment_snapshots"]) == set(members)
    assert {value["adjustment_snapshot"]["initial_factor"] for value in result["adjustment_snapshots"].values()} == {"1", "2"}
    assert "adjustment_snapshot" not in result
    assert result["financial_corporate_actions"] == []


def test_strategy_snapshot_context_rejects_cross_instrument():
    payload = {"contract_version": "runtime-minute-adjustment-snapshot-v2", "snapshots": {"600000.XSHG": member()}}
    with pytest.raises(ValueError, match="证券键"):
        strategy_snapshot_context(payload, source_bars_hash="b" * 64)


@pytest.mark.parametrize("field", ["candidate_actions", "financial_corporate_actions", "effective_times", "previous_closes"])
def test_strategy_snapshot_context_requires_complete_pit(field):
    payload = member()
    payload.pop(field)
    with pytest.raises(ValueError):
        strategy_snapshot_context(payload, source_bars_hash="b" * 64)






def test_multi_pre_window_uses_own_factor_and_rejects_identity_drift():
    from research_pipeline.runtime.adapters.minute_research import _pre_window_rebaser
    source = {code: member(code, factor) for code, factor in (("000001.XSHE", "1"), ("600000.XSHG", "2"))}
    context = strategy_snapshot_context({"contract_version": "runtime-minute-adjustment-snapshot-v2", "snapshots": source}, source_bars_hash="b" * 64)
    contexts = context["adjustment_snapshots"]
    payload = {
        "price_mode": "post", "source_bars_snapshot_hash": "b" * 64,
        "adjustment_snapshots": contexts,
        "source_snapshot_hash": typed_canonical_hash({"bars": "b" * 64, "adjustment_snapshots": contexts}),
        "adjustment_snapshot_identity_hash": typed_canonical_hash({code: item["adjustment_snapshot_identity_hash"] for code, item in contexts.items()}),
    }
    transform = _pre_window_rebaser(payload)
    observed = datetime(2024, 1, 2, 10, 0, tzinfo=TZ)
    rows = []
    for code, factor in (("000001.XSHE", 1), ("600000.XSHG", 2)):
        row = {"instrument": code, "bar_end": observed, "adjustment_mode": "post", "factor": factor,
               "factor_snapshot_hash": contexts[code]["adjustment_snapshot_identity_hash"], "close": 10 * factor, "volume": 100 / factor}
        result = transform([row], observed)[0]
        assert result["close"] == 10
        assert result["volume"] == 100
        assert result["adjustment_anchor_factor"] == factor
        rows.append(row)
    with pytest.raises(ValueError, match="同一证券"):
        transform(rows, observed)
    with pytest.raises(ValueError, match="身份不一致"):
        _pre_window_rebaser({**payload, "source_snapshot_hash": "f" * 64})
    swapped = deepcopy(payload)
    swapped["adjustment_snapshots"]["000001.XSHE"] = contexts["600000.XSHG"]
    with pytest.raises(ValueError, match="错配"):
        _pre_window_rebaser(swapped)
