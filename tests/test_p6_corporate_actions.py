from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from research_pipeline.domain import CorporateAction, DomainContractError, resolve_corporate_actions
from research_pipeline.platform.canonical import typed_canonical_hash
from research_pipeline.domain.corporate_action_source import (
    CorporateActionRecordPosition,
    compile_cn_etf_corporate_action_rows,
    compile_cn_stock_corporate_action_rows,
    compile_corporate_action,
    compile_corporate_action_share_arrival,
    corporate_action_snapshot_hash,
)
from research_pipeline.domain.financial_events import FinancialEvent
from research_pipeline.domain.corporate_actions import CorporateActionError


TZ = ZoneInfo("Asia/Shanghai")
INSTRUMENT = "b" * 64
RULE = "a" * 64
RECORD_DATE = date(2026, 6, 4)
EX_DATE = date(2026, 6, 5)
PAY_DATE = date(2026, 6, 9)


def _time(day: int, hour: int = 9, minute: int = 15) -> datetime:
    return datetime(2026, 6, day, hour, minute, tzinfo=TZ)


def _action(kind: str = "cash_dividend", **changes: object) -> CorporateAction:
    values = {
        "action_id": "cash-001", "revision": 1, "kind": kind,
        "instrument_hash": INSTRUMENT, "announcement_available_time": _time(2),
        "record_date": RECORD_DATE, "ex_date": EX_DATE, "effective_date": EX_DATE,
        "pay_date": PAY_DATE, "cash_per_share_units": 20,
        "contract_version": 2, "source_ref": "snapshot:implementation:001",
    }
    if kind in {"stock_dividend", "split", "reverse_split"}:
        values.update({
            "cash_per_share_units": 0, "ratio_numerator": 2, "ratio_denominator": 1,
            "shares_arrival_date": date(2026, 6, 8), "shares_sellable_date": PAY_DATE,
        })
    if kind == "delisting_cash":
        values.update({
            "cash_per_share_units": 200, "trading_termination_date": EX_DATE,
            "settlement_available_time": _time(4, 10, 0),
            "source_ref": "snapshot:liquidation:001",
        })
    values.update(changes)
    return CorporateAction(**values)


def _record(quantity: int = 100, **changes: object) -> CorporateActionRecordPosition:
    values = {
        "instrument_hash": INSTRUMENT, "record_time": _time(4, 15, 0),
        "quantity": quantity, "source_ref": "ledger:2026-06-04:close",
    }
    values.update(changes)
    return CorporateActionRecordPosition(**values)


def _compile(action: CorporateAction, **changes: object) -> FinancialEvent:
    kwargs = {
        "held_quantity": 100, "effective_time": _time(5), "group_id": "stock",
        "rule_hash": RULE, "record_position": _record(),
    }
    kwargs.update(changes)
    return compile_corporate_action(action, **kwargs)[0]


def test_v1_archive_round_trip_keeps_original_payload_and_identity() -> None:
    payload = {
        "action_id": "archive", "revision": 1, "kind": "cash_dividend",
        "instrument_hash": INSTRUMENT, "announcement_available_time": _time(2).isoformat(),
        "record_date": RECORD_DATE.isoformat(), "ex_date": EX_DATE.isoformat(),
        "effective_date": EX_DATE.isoformat(), "pay_date": PAY_DATE.isoformat(),
        "cash_per_share_units": 20, "cash_per_share_microunits": 0,
        "ratio_numerator": 0, "ratio_denominator": 1, "exercise_price_units": 0,
        "new_code": None,
    }
    action = CorporateAction.from_dict(payload)
    assert action.contract_version == 1
    assert action.to_dict() == payload
    assert action.action_hash == typed_canonical_hash(payload)
    assert corporate_action_snapshot_hash((action,)) == typed_canonical_hash([payload])


def test_v2_archive_round_trip_has_explicit_new_identity() -> None:
    action = _action("stock_dividend")
    assert CorporateAction.from_dict(action.to_dict()) == action
    assert action.to_dict()["contract_version"] == 2
    assert action.to_dict()["shares_arrival_date"] == "2026-06-08"
    assert action.to_dict()["shares_sellable_date"] == "2026-06-09"
    legacy = replace(
        action, contract_version=1, source_ref=None, shares_arrival_date=None,
        shares_sellable_date=None,
    )
    assert legacy.action_hash != action.action_hash


def test_v1_cannot_silently_accept_new_facts_or_unknown_archive_fields() -> None:
    with pytest.raises(DomainContractError, match="显式"):
        _action(contract_version=1)
    payload = _action().to_dict()
    payload["unknown"] = "extra"
    with pytest.raises(DomainContractError, match="字段"):
        CorporateAction.from_dict(payload)
    payload.pop("unknown")
    payload.pop("contract_version")
    with pytest.raises(DomainContractError, match="字段"):
        CorporateAction.from_dict(payload)


def test_latest_visible_revision_is_chosen_before_filtering_effective_date() -> None:
    original = _action()
    revised = replace(
        original, revision=2, announcement_available_time=_time(4, 12, 0),
        ex_date=date(2026, 6, 8), effective_date=date(2026, 6, 8),
    )
    assert resolve_corporate_actions(
        (original, revised), as_of=_time(5), effective_date=EX_DATE,
    ) == ()
    assert resolve_corporate_actions(
        (original, revised), as_of=_time(8), effective_date=date(2026, 6, 8),
    ) == (revised,)
    assert resolve_corporate_actions(
        (original, revised), as_of=_time(3), effective_date=EX_DATE,
    ) == (original,)


def test_conflicting_visible_revision_on_other_effective_date_is_rejected() -> None:
    original = _action()
    conflict = replace(original, effective_date=date(2026, 6, 8))
    with pytest.raises(DomainContractError, match="冲突"):
        resolve_corporate_actions((original, conflict), as_of=_time(5), effective_date=EX_DATE)


def test_revision_after_record_uses_original_record_holdings_and_visible_rate() -> None:
    revised = _action(revision=2, announcement_available_time=_time(4, 16, 0), cash_per_share_units=30)
    event = _compile(revised, held_quantity=0)
    assert event.values()["cash_receivable_units"] == 3_000
    assert event.values()["registered_quantity"] == 100
    assert event.values()["action_revision"] == 2
    assert event.values()["record_position"] == _record().to_dict()


def test_purchase_after_zero_record_holdings_has_no_dividend() -> None:
    event = _compile(_action(), record_position=_record(0), held_quantity=100)
    assert event.values()["cash_delta_units"] == 0
    assert "cash_receivable_units" not in event.values()


@pytest.mark.parametrize("record", [
    None, _record(instrument_hash="c" * 64), _record(record_time=_time(3, 15, 0)),
])
def test_missing_or_wrong_record_holdings_cannot_use_current_holdings(record: object) -> None:
    with pytest.raises(CorporateActionError, match="登记持仓"):
        _compile(_action(), record_position=record)


def test_same_day_future_record_close_cannot_be_used_at_open() -> None:
    action = _action(record_date=EX_DATE)
    with pytest.raises(CorporateActionError, match="可见时点"):
        _compile(action, record_position=_record(record_time=_time(5, 15, 0)))


def test_reverse_split_rounding_does_not_create_phantom_frozen_shares() -> None:
    event = _compile(
        _action("reverse_split", ratio_numerator=1, ratio_denominator=2,
                shares_arrival_date=EX_DATE, shares_sellable_date=EX_DATE),
        held_quantity=2, record_position=_record(2),
        position_buckets={"sellable": 1, "unsettled": 1, "frozen": 0},
    )
    assert event.values()["frozen_delta"] == 0
    assert sum(event.values()[key] for key in ("sellable_delta", "unsettled_delta", "frozen_delta")) == -1


def test_fractional_cent_price_is_rounded_at_total_record_entitlement() -> None:
    action = _action(cash_per_share_units=0, cash_per_share_microunits=7_900)
    event = _compile(action, held_quantity=0)
    assert event.values()["cash_receivable_units"] == 79


def test_delisting_consumes_all_current_buckets_and_uses_fractional_cent_price() -> None:
    event = _compile(
        _action("delisting_cash", cash_per_share_units=0, cash_per_share_microunits=2_000_100),
        position_buckets={"sellable": 40, "unsettled": 30, "frozen": 30},
    )
    assert event.values()["sellable_delta"] == -40
    assert event.values()["unsettled_delta"] == -30
    assert event.values()["frozen_delta"] == -30
    assert event.values()["cancel_position_entitlements"] is True
    assert event.values()["cash_receivable_units"] == 20_001


@pytest.mark.parametrize("changes", [
    {"source_ref": None}, {"settlement_available_time": None},
    {"trading_termination_date": None}, {"cash_per_share_units": 0},
    {"trading_termination_date": date(2026, 6, 8)},
])
def test_delisting_missing_legal_facts_cannot_be_admitted(changes: dict[str, object]) -> None:
    with pytest.raises(DomainContractError):
        _action("delisting_cash", **changes)


def test_future_liquidation_price_cannot_be_used_early() -> None:
    action = _action("delisting_cash", settlement_available_time=_time(8))
    with pytest.raises(CorporateActionError, match="清算价格.*尚不可见"):
        _compile(action, position_buckets={"sellable": 100, "unsettled": 0, "frozen": 0})


def test_old_unsourced_delisting_fact_remains_readable_but_cannot_create_new_cash() -> None:
    legacy = replace(
        _action("delisting_cash"), contract_version=1, source_ref=None,
        settlement_available_time=None, trading_termination_date=None,
    )
    assert CorporateAction.from_dict(legacy.to_dict()) == legacy
    with pytest.raises(CorporateActionError, match="清算来源"):
        _compile(legacy)


def test_action_and_arrival_reject_wrong_date_and_future_announcement() -> None:
    with pytest.raises(CorporateActionError, match="生效日"):
        _compile(_action(), effective_time=_time(8))
    with pytest.raises(CorporateActionError, match="尚不可见"):
        _compile(_action(announcement_available_time=_time(5, 10, 0)))
    with pytest.raises(CorporateActionError, match="股份到账日"):
        compile_corporate_action_share_arrival(
            _action("split"), record_position=_record(), effective_time=_time(9),
            group_id="stock", rule_hash=RULE,
        )


def _stock_row() -> dict[str, object]:
    return {
        "action_id": 1, "code": "000001.XSHE", "announcement_date": date(2026, 6, 1),
        "record_date": RECORD_DATE, "ex_date": EX_DATE,
        "stock_arrival_date": date(2026, 6, 8), "listing_date": date(2026, 6, 9),
        "transfer_arrival_date": date(2026, 6, 9),
        "cash_arrival_date": date(2026, 6, 9), "stock_dividend_per_ten": 2,
        "transfer_per_ten": 1, "cash_per_ten": "0.079", "plan_progress": "实施方案",
        "source_ref": "snapshot:STK_XR_XD:1",
    }


SESSIONS = tuple(date(2026, 6, day) for day in (1, 2, 3, 4, 5, 8, 9))


def test_stock_row_compiler_reuses_existing_ratios_with_independent_share_dates() -> None:
    cash, shares, transfer = compile_cn_stock_corporate_action_rows(
        (_stock_row(),), trading_sessions=SESSIONS, contract_version=2,
    )
    assert cash.cash_per_share_microunits == 7_900
    assert shares.ratio_numerator == 6 and shares.ratio_denominator == 5
    assert transfer.ratio_numerator == 11 and transfer.ratio_denominator == 10
    assert transfer.action_id == "1:transfer"
    assert transfer.shares_arrival_date == date(2026, 6, 9)
    assert transfer.shares_sellable_date == PAY_DATE
    assert shares.shares_arrival_date == date(2026, 6, 8)
    assert shares.shares_sellable_date == PAY_DATE
    assert shares.pay_date == date(2026, 6, 8)
    assert cash.contract_version == shares.contract_version == 2


@pytest.mark.parametrize("field", ["cash_arrival_date", "stock_arrival_date", "transfer_arrival_date", "listing_date", "source_ref"])
def test_v2_stock_compiler_does_not_invent_missing_arrival_or_source(field: str) -> None:
    row = _stock_row()
    row[field] = None
    with pytest.raises(CorporateActionError):
        compile_cn_stock_corporate_action_rows((row,), trading_sessions=SESSIONS, contract_version=2)


@pytest.mark.parametrize("field,expected_ids", [
    ("cash_arrival_date", {"1:stock", "1:transfer"}),
    ("stock_arrival_date", {"1:cash", "1:transfer"}),
    ("transfer_arrival_date", {"1:cash", "1:stock"}),
    ("listing_date", {"1:cash"}),
])
def test_explicit_null_date_policy_omits_only_corresponding_financial_events(field, expected_ids):
    row = {**_stock_row(), field: None}
    actions = compile_cn_stock_corporate_action_rows(
        (row,), trading_sessions=SESSIONS, contract_version=2, missing_date_policy="omit_event",
    )
    assert {action.action_id for action in actions} == expected_ids
    complete = compile_cn_stock_corporate_action_rows((_stock_row(),), trading_sessions=SESSIONS, contract_version=2)
    assert {action.action_id: action for action in actions} == {
        action.action_id: action for action in complete if action.action_id in expected_ids}


def test_null_date_policy_does_not_remove_price_adjustment_or_hide_invalid_dates():
    row = {**_stock_row(), "transfer_arrival_date": None}
    adjustment = compile_cn_stock_corporate_action_rows((row,), trading_sessions=SESSIONS)
    assert next(action for action in adjustment if action.kind == "stock_dividend").ratio_numerator == 13
    with pytest.raises(CorporateActionError, match="复权事件"):
        compile_cn_stock_corporate_action_rows((row,), trading_sessions=SESSIONS, missing_date_policy="omit_event")
    with pytest.raises(CorporateActionError):
        compile_cn_stock_corporate_action_rows(
            ({**_stock_row(), "transfer_arrival_date": ""},), trading_sessions=SESSIONS,
            contract_version=2, missing_date_policy="omit_event")
    with pytest.raises(CorporateActionError, match="source_ref"):
        compile_cn_stock_corporate_action_rows(
            ({**_stock_row(), "source_ref": None},), trading_sessions=SESSIONS,
            contract_version=2, missing_date_policy="omit_event")


def test_share_dates_out_of_order_are_not_clamped_to_ex_date() -> None:
    row = {**_stock_row(), "stock_arrival_date": date(2026, 6, 9), "listing_date": date(2026, 6, 8)}
    with pytest.raises(DomainContractError, match="顺序"):
        compile_cn_stock_corporate_action_rows((row,), trading_sessions=SESSIONS, contract_version=2)
    with pytest.raises(DomainContractError, match="顺序"):
        compile_cn_stock_corporate_action_rows(
            ({**_stock_row(), "cash_arrival_date": RECORD_DATE},),
            trading_sessions=SESSIONS, contract_version=2,
        )


def test_same_day_source_revision_after_ex_open_is_not_backdated() -> None:
    row = {**_stock_row(), "source_revised_at": _time(5, 10, 0)}
    with pytest.raises(CorporateActionError, match="不可见"):
        compile_cn_stock_corporate_action_rows((row,), trading_sessions=SESSIONS, contract_version=2)
    actions = compile_cn_stock_corporate_action_rows(
        (row,), trading_sessions=SESSIONS, contract_version=2, allow_post_effective_visibility=True,
    )
    assert resolve_corporate_actions(actions, as_of=_time(5), effective_date=EX_DATE) == ()


def test_etf_v2_retains_arrival_sellable_and_revised_source_visibility() -> None:
    row = {
        "action_id": 2, "code": "510300", "publication_date": date(2026, 6, 1),
        "process_id": 405002, "cash_per_share": None, "split_ratio": "0.5",
        "event": "份额合并", "record_date": RECORD_DATE, "ex_date": EX_DATE,
        "pay_date": EX_DATE, "status": 0, "source_added_at": _time(1, 10, 0),
        "source_revised_at": _time(1, 10, 0), "source_ref": "snapshot:FUND_DIVIDEND:2",
        "shares_arrival_date": date(2026, 6, 8), "shares_sellable_date": PAY_DATE,
    }
    action = compile_cn_etf_corporate_action_rows(
        (row,), trading_sessions=SESSIONS, as_of=_time(9), contract_version=2,
    )[0]
    assert action.kind == "reverse_split"
    assert action.shares_arrival_date == date(2026, 6, 8)
    assert action.shares_sellable_date == PAY_DATE
    with pytest.raises(CorporateActionError, match="不可见"):
        compile_cn_etf_corporate_action_rows(
            ({**row, "source_revised_at": _time(5, 10, 0)},),
            trading_sessions=SESSIONS, as_of=_time(9), contract_version=2,
        )


def test_visible_revision_conflict_is_rejected_even_after_newer_revision() -> None:
    original = _action()
    conflict = replace(original, cash_per_share_units=30)
    newer = replace(original, revision=2, cash_per_share_units=40)
    with pytest.raises(DomainContractError, match="冲突"):
        resolve_corporate_actions((newer, original, conflict), as_of=_time(5), effective_date=EX_DATE)


@pytest.mark.parametrize("kind,numerator,denominator", [
    ("stock_dividend", 1, 2), ("split", 1, 2), ("reverse_split", 2, 1),
])
def test_v2_share_ratio_direction_matches_declared_action(kind: str, numerator: int, denominator: int) -> None:
    with pytest.raises(DomainContractError, match="比例"):
        _action(kind, ratio_numerator=numerator, ratio_denominator=denominator)


def test_transfer_only_does_not_require_absent_bonus_or_cash_arrival() -> None:
    row = {
        **_stock_row(), "cash_per_ten": 0, "cash_arrival_date": None,
        "stock_dividend_per_ten": 0, "stock_arrival_date": None,
    }
    action, = compile_cn_stock_corporate_action_rows(
        (row,), trading_sessions=SESSIONS, contract_version=2,
    )
    assert action.action_id == "1:transfer"
    assert action.shares_arrival_date == PAY_DATE
    assert action.ratio_numerator == 11
    assert action.ratio_denominator == 10


def test_bonus_only_does_not_require_absent_capitalization_arrival() -> None:
    row = {**_stock_row(), "transfer_per_ten": 0, "transfer_arrival_date": None}
    cash, bonus = compile_cn_stock_corporate_action_rows(
        (row,), trading_sessions=SESSIONS, contract_version=2,
    )
    assert cash.action_id == "1:cash"
    assert bonus.action_id == "1:stock"
    assert bonus.shares_arrival_date == date(2026, 6, 8)


def test_each_distribution_rejects_fractional_registered_share_entitlement() -> None:
    row = {**_stock_row(), "stock_dividend_per_ten": 1, "transfer_per_ten": 1}
    actions = compile_cn_stock_corporate_action_rows(
        (row,), trading_sessions=SESSIONS, contract_version=2,
    )
    record = _record(5, instrument_hash=actions[0].instrument_hash)
    shares = [action for action in actions if action.kind == "stock_dividend"]
    assert len(shares) == 2
    for action in shares:
        with pytest.raises(CorporateActionError, match="零碎股"):
            _compile(action, held_quantity=5, record_position=record)
        with pytest.raises(CorporateActionError, match="零碎股"):
            compile_corporate_action_share_arrival(action, record_position=record,
                effective_time=datetime.combine(action.shares_arrival_date,
                    datetime.min.time().replace(hour=9, minute=30), TZ),
                group_id="stock", rule_hash=RULE)


def test_legacy_row_compilation_keeps_combined_share_identity() -> None:
    actions = compile_cn_stock_corporate_action_rows(
        (_stock_row(),), trading_sessions=SESSIONS, contract_version=1,
    )
    assert tuple(action.action_id for action in actions) == ("1:cash", "1:stock")
    assert actions[1].ratio_numerator == 13
    assert actions[1].ratio_denominator == 10
    assert all("contract_version" not in action.to_dict() for action in actions)
