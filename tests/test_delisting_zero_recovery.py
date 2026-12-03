"""退市零回收的声明、账户损失与时间边界。"""
from dataclasses import replace
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from research_pipeline.domain import CorporateAction, InstrumentKey
from research_pipeline.domain.corporate_action_source import compile_corporate_action
ZONE = ZoneInfo("Asia/Shanghai")


def _delisting_action():
    visible = datetime(2006, 5, 25, 15, tzinfo=ZONE)
    return CorporateAction(
        action_id="qilu-exit", revision=1, kind="delisting_cash",
        instrument_hash=InstrumentKey("600002.XSHG", "cn_stock", "XSHG", "CNY", "stock").instrument_hash,
        announcement_available_time=visible, record_date=date(2006, 5, 25),
        ex_date=date(2006, 5, 26), effective_date=date(2006, 5, 26), pay_date=date(2006, 6, 2),
        cash_per_share_units=1018, contract_version=2, source_ref="fixture:qilu-irrevocable-offer",
        trading_termination_date=date(2006, 5, 26), settlement_available_time=visible,
    )


def _zero_action():
    return replace(_delisting_action(), cash_per_share_units=0,
                   recovery_assumption="zero_recovery", source_ref="assumption:zero-recovery")


def test_zero_recovery_requires_explicit_assumption_and_preserves_existing_payload():
    original = _delisting_action()
    assert "recovery_assumption" not in original.to_dict()
    assert CorporateAction.from_dict(original.to_dict()).action_hash == original.action_hash
    with pytest.raises(ValueError, match="正清算价格"):
        replace(original, cash_per_share_units=0)
    with pytest.raises(ValueError, match="现金清算金额"):
        replace(original, recovery_assumption="zero_recovery")
    action = _zero_action()
    assert CorporateAction.from_dict(action.to_dict()) == action
    assert action.to_dict()["recovery_assumption"] == "zero_recovery"
    with pytest.raises(ValueError, match="仅适用于"):
        replace(action, contract_version=1)
    with pytest.raises(ValueError, match="仅适用于"):
        replace(action, kind="cash_dividend")


def test_zero_recovery_clears_all_buckets_without_cash_or_fictitious_trade():
    action = _zero_action()
    at = datetime(2006, 5, 26, 9, tzinfo=ZONE)
    events = compile_corporate_action(action, held_quantity=100,
        effective_time=at, group_id="default", rule_hash="a" * 64,
        position_buckets={"sellable": 50, "unsettled": 30, "frozen": 20})
    assert len(events) == 1
    payload = dict(events[0].payload)
    assert payload["sellable_delta"] == -50
    assert payload["unsettled_delta"] == -30
    assert payload["frozen_delta"] == -20
    assert payload["cash_delta_units"] == 0
    assert payload["recovery_assumption"] == "zero_recovery"
    assert payload["cancel_position_entitlements"] is True


