"""现货独立上下比例、参考价时点及完整市场准入；不使用数据库。"""

from datetime import datetime

import pytest

from research_pipeline.domain import MinuteRuleResolver, MinuteRuleSnapshotBundle
from research_pipeline.domain.minute_rule_snapshots import MinuteRuleSnapshotError
from research_pipeline.domain.cash_price_limits import CashPriceLimitError, resolve_cash_price_limits
from tests.test_minute_project_scope import CODE, START, admit, project_inputs, seal


def prices(**updates):
    return {
        "price_limit_mode": "bounded", "price_scale": 2,
        "reference_price_kind": "issue_price", "reference_price_units": 3221,
        "price_limit_up_ratio_ppm": 440000, "price_limit_down_ratio_ppm": 360000,
        "high_limit_units": 4638, "low_limit_units": 2061,
        "reference_price_available_at": "2024-01-05T09:00:00+08:00",
        "price_limit_rounding": "half_up_to_quote_unit",
        "stock_board": "sh_main", "listing_phase": "ipo", **updates,
    }


@pytest.mark.parametrize("updates,expected", [
    ({}, (4638, 2061)),
    ({"reference_price_kind": "previous_close", "listing_phase": "regular",
      "reference_price_units": 1000, "price_limit_up_ratio_ppm": 300000,
      "price_limit_down_ratio_ppm": 100000, "high_limit_units": 1300, "low_limit_units": 900}, (1300, 900)),
    ({"reference_price_units": 1000, "price_limit_up_ratio_ppm": 1500000,
      "price_limit_down_ratio_ppm": 200000, "high_limit_units": 2500, "low_limit_units": 800}, (2500, 800)),
    ({"reference_price_units": 1005, "price_limit_up_ratio_ppm": 100000,
      "price_limit_down_ratio_ppm": 100000, "high_limit_units": 1106, "low_limit_units": 905}, (1106, 905)),
])
def test_independent_ratios_and_quote_unit_rounding(updates, expected):
    result = resolve_cash_price_limits(prices(**updates), decision_at=START)
    assert (result.high_limit_units, result.low_limit_units) == expected


@pytest.mark.parametrize("ratio,high,low", [(50000, 1050, 950), (100000, 1100, 900),
                                           (200000, 1200, 800), (300000, 1300, 700)])
def test_symmetric_previous_close_shorthand(ratio, high, low):
    result = resolve_cash_price_limits({
        "price_limit_mode": "bounded", "price_scale": 2,
        "reference_previous_close_units": 1000, "price_limit_ratio_ppm": ratio,
        "high_limit_units": high, "low_limit_units": low,
        "reference_price_available_at": START.isoformat(), "price_limit_rounding": "half_up_to_quote_unit",
    }, decision_at=START)
    assert (result.high_limit_units, result.low_limit_units) == (high, low)


@pytest.mark.parametrize("updates", [
    {"reference_previous_close_units": 3221}, {"price_limit_ratio_ppm": None},
    {"reference_price_kind": "close"}, {"reference_price_units": 0},
    {"reference_price_units": True}, {"price_limit_up_ratio_ppm": -1},
    {"price_limit_down_ratio_ppm": 1000000}, {"price_limit_down_ratio_ppm": 0},
    {"price_limit_up_ratio_ppm": 440000.0}, {"listing_phase": "regular"},
    {"stock_board": None}, {"etf_category": "equity"},
    {"high_limit_units": 4639}, {"low_limit_units": 2060},
    {"price_limit_rounding": "floor"},
    {"reference_price_available_at": "2024-01-08T09:31:00+08:00"},
    {"reference_price_available_at": "2024-01-08T09:00:00"},
    {"price_limit_mode": "unbounded"}, {"price_limit_mode": "suspended"},
])
def test_invalid_price_rules_are_rejected(updates):
    with pytest.raises(CashPriceLimitError):
        resolve_cash_price_limits(prices(**updates), decision_at=START)


@pytest.mark.parametrize("field", ["reference_price_kind", "reference_price_units",
                                  "price_limit_up_ratio_ppm", "price_limit_down_ratio_ppm"])
def test_explicit_reference_requires_complete_fields(field):
    values = prices()
    values.pop(field)
    with pytest.raises(CashPriceLimitError, match="字段缺失"):
        resolve_cash_price_limits(values, decision_at=START)


def issue_scope(**updates):
    sessions, rules = project_inputs(codes=(CODE,))
    payload = rules.to_dict()
    for row in payload["rules"]:
        if row["rule_id"].endswith(".instrument_lifecycle.v1"):
            row["parameters"].update(listing_phase="ipo", listed_date="2024-01-08")
        if row["rule_id"].endswith(".price_limit.v1"):
            row["parameters"] = {key: value for key, value in prices(**updates).items()
                                 if key not in {"stock_board", "listing_phase"}}
    return sessions, seal(payload, MinuteRuleSnapshotBundle)


def test_issue_price_survives_admission_serialization_and_resolution():
    sessions, rules = issue_scope()
    admit(sessions, rules)
    rules = MinuteRuleSnapshotBundle.from_dict(rules.to_dict())
    rule = MinuteRuleResolver(rules).resolve_rule(
        rule_id="rule.cn_stock.price_limit.v1", instrument_id=CODE,
        effective_on=START.date(), as_of=START,
    )
    parameters = dict(rule.parameters)
    assert parameters["reference_price_units"] == 3221
    assert parameters["price_limit_down_ratio_ppm"] == 360000
    assert parameters["reference_price_kind"] == "issue_price"


@pytest.mark.parametrize("updates", [
    {"high_limit_units": 4639},
    {"reference_price_available_at": "2024-01-08T09:31:00+08:00"},
    {"price_limit_ratio_ppm": 440000},
])
def test_admission_rejects_invalid_rules_without_running_strategy(updates):
    sessions, rules = issue_scope(**updates)
    with pytest.raises(MinuteRuleSnapshotError, match="请求价格规则无效"):
        admit(sessions, rules)


def test_issue_reference_cannot_override_regular_lifecycle():
    sessions, rules = issue_scope()
    payload = rules.to_dict()
    for row in payload["rules"]:
        if row["rule_id"].endswith(".instrument_lifecycle.v1"):
            row["parameters"]["listing_phase"] = "regular"
    with pytest.raises(MinuteRuleSnapshotError, match="IPO阶段"):
        admit(sessions, seal(payload, MinuteRuleSnapshotBundle))


def test_changed_reference_changes_frozen_rule_identity():
    _, original = issue_scope()
    _, changed = issue_scope(reference_price_units=1000, high_limit_units=1440, low_limit_units=640)
    assert original.bundle_hash != changed.bundle_hash


def test_unbounded_and_suspended_keep_their_price_semantics():
    unbounded = resolve_cash_price_limits({"price_limit_mode": "unbounded", "price_scale": 2}, decision_at=START)
    assert unbounded.high_limit_units is unbounded.low_limit_units is None
    suspended = resolve_cash_price_limits({
        "price_limit_mode": "suspended", "price_scale": 2, "paused": True, "trading_status": "suspended",
        "high_limit_units": 0, "low_limit_units": 0, "reference_previous_close_units": 1000,
        "reference_price_available_at": START.isoformat(),
    }, decision_at=START)
    assert suspended.high_limit_units == suspended.low_limit_units == 0
