"""期货正式输入的会话、规则、精度和结算时点；不连接数据库。"""
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta
import json
from types import SimpleNamespace as NS

import pyarrow as pa
import pytest

from research_pipeline.domain import (
    SessionPolicyBundle, MinuteRuleSnapshotBundle, load_session_policy_bundle,
    load_minute_rule_snapshot_bundle,
)
from research_pipeline.domain.minute_request_scope import minute_request_sessions, require_minute_request_coverage
from research_pipeline.domain.minute_rule_snapshots import PROJECT_RULE_BUNDLE_VERSION
from research_pipeline.domain.session_calendar import PROJECT_SESSION_BUNDLE_VERSION, PROJECT_SESSION_POLICY_VERSION
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.runtime.lean.inputs import FuturesCalendar, FuturesInputs, FuturesSettlementSource
from research_pipeline.runtime.lean.inputs import _convert_bar_batch


AG, IF = "AG2406.XSGE", "IF2401.CCFX"
DAYS = ("2024-01-03", "2024-01-04")
START = datetime.fromisoformat("2024-01-02T21:00:00+08:00")
END = datetime.fromisoformat("2024-01-04T15:01:00+08:00")


def seal(payload, cls):
    payload["bundle_hash"] = typed_canonical_hash({key: value for key, value in payload.items() if key != "bundle_hash"})
    return cls.from_dict(payload)


def futures_scope():
    calendar = load_session_policy_bundle().to_dict()
    policies = []
    for code in (AG, IF):
        item = deepcopy(next(row for row in calendar["policies"] if row["instrument"]["instrument_id"] == code))
        item.update(policy_id="fixture.future." + code, revision=1, previous_policy_hash=None,
                    contract_version=PROJECT_SESSION_POLICY_VERSION, available_at="2024-01-01T00:00:00+08:00",
                    effective_from="2024-01-03", effective_to="2024-01-05",
                    trading_dates=[*DAYS, "2024-01-05"])
        item["evidence_hashes"].append(dict(source_id="fixture.futures", content_hash="f" * 64))
        item["evidence_hashes"].sort(key=lambda row: row["source_id"])
        policies.append(item)
    calendar.update(contract_version=PROJECT_SESSION_BUNDLE_VERSION,
                    policies=sorted(policies, key=lambda row: (row["policy_id"], row["revision"], row["instrument"]["instrument_id"])))
    calendar = seal(calendar, SessionPolicyBundle)
    cal = FuturesCalendar(calendar, (AG, IF))
    payload = load_minute_rule_snapshot_bundle().to_dict()
    for source in payload["sources"]:
        if source["source_kind"] == "repository_snapshot":
            source["locator"] = "fixture://futures-calendar#" + calendar.bundle_hash
    payload["sources"].append(dict(source_id="fixture.futures", source_kind="repository_evidence",
        locator="fixture://futures-rules", published_on="2024-01-01", claim_ceiling="research_observation",
        contract_version="minute-rule-source-v1"))
    payload["sources"].sort(key=lambda row: row["source_id"])
    rows = []
    for code in (AG, IF):
        scale = 2 if code == AG else 1
        parameters = dict(
            contract_lifecycle=dict(listed_date="2023-01-01", last_trade_date="2024-06-17",
                exit_deadline="2024-06-14T15:00:00+08:00", product_code="AG" if code == AG else "IF"),
            contract_multiplier=dict(contract_multiplier=15 if code == AG else 300),
            price_tick=dict(price_scale=scale, price_tick_units=100 if code == AG else 2),
            session=dict(session_policy_id="fixture.future." + code),
            margin=dict(long_margin_ppm=90000, short_margin_ppm=100000),
            fee_schedule=dict(open_fee_per_contract_units=100, close_fee_per_contract_units=100,
                              close_today_fee_per_contract_units=200),
            delivery_expiry=dict(exit_deadline="2024-06-14T15:00:00+08:00", close_priority="yesterday_first"),
            actual_contract_mapping=dict(actual_contract_id=code))
        for kind, values in parameters.items():
            rows.append(dict(rule_id="rule.cn_futures." + kind + ".v1", revision=1, instrument_id=code,
                asset_class="cn_future", status="supported", effective_from=DAYS[0], effective_to=DAYS[-1],
                available_at="2024-01-01T00:00:00+08:00", source_ids=["fixture.futures"], parameters=values,
                unsupported_reason=None, contract_version="minute-rule-snapshot-v1"))
        for index, day in enumerate(DAYS):
            for kind, at, values in (
                ("price_limit", "2024-01-01T00:00:00+08:00", dict(price_scale=scale,
                    low_limit_units=50 * 10 ** scale, high_limit_units=200 * 10 ** scale,
                    reference_price_available_at="2024-01-01T00:00:00+08:00")),
                ("settlement", cal.next_open(code, day).isoformat(), dict(price_scale=scale,
                    settlement_price_units=(108 + index) * 10 ** scale,
                    settlement_availability_semantics="next_session_open_after_1700")),
            ):
                rows.append(dict(rule_id="rule.cn_futures." + kind + ".v1", revision=index + 1,
                    instrument_id=code, asset_class="cn_future", status="supported", effective_from=day,
                    effective_to=day, available_at=at, source_ids=["fixture.futures"], parameters=values,
                    unsupported_reason=None, contract_version="minute-rule-snapshot-v1"))
    payload.update(contract_version=PROJECT_RULE_BUNDLE_VERSION,
                   instruments=sorted((item["instrument"] for item in policies), key=lambda item: item["instrument_id"]),
                   rules=sorted(rows, key=lambda item: (item["instrument_id"], item["rule_id"], item["revision"])))
    return NS(calendar=calendar, rules=seal(payload, MinuteRuleSnapshotBundle), reference={"name": "futures"})


def test_project_futures_scope_admits_complete_first_night_and_next_session_settlement():
    scope = futures_scope()
    require_minute_request_coverage(scope.rules, scope.calendar, instruments=(AG, IF), start_at=START, end_at=END)
    sessions = list(minute_request_sessions(scope.calendar, instruments=(AG,), start_at=START, end_at=END))
    assert [day.isoformat() for _, day, _, _ in sessions] == list(DAYS)
    assert sessions[0][2] == START
    inputs = FuturesInputs(scope, (AG, IF), DAYS)
    assert inputs.contracts[AG]["product"] == "AG"
    assert inputs.contracts[IF]["product"] == "IF"
    assert inputs.contracts[AG]["price_scale"] == 2
    assert inputs.contracts[IF]["price_scale"] == 1
    assert inputs.start_at == START
    assert inputs.end_at.isoformat() == "2024-01-05T09:30:00+08:00"
    assert inputs.settlement_only["start_at"] == "2024-01-04T15:00:00+08:00"
    assert len(inputs.sessions) == 4
    assert inputs._rules[DAYS[0]][0]["parameters"]["close_today_fee_per_contract_units"] == 200


def test_each_contract_settlement_keeps_its_trading_date_and_actual_visible_time():
    inputs = FuturesInputs(futures_scope(), (AG, IF), DAYS)
    source = FuturesSettlementSource(NS(), {}, {}, inputs)
    assert source.for_header(DAYS[0]) == []
    events = source.for_header(DAYS[1])
    assert [(row["instrument_id"], row["trading_date"], row["available_at"]) for row in events] == [
        (AG, DAYS[0], "2024-01-03T21:00:00+08:00"),
        (IF, DAYS[0], "2024-01-04T09:30:00+08:00"),
        (AG, DAYS[1], "2024-01-04T21:00:00+08:00"),
        (IF, DAYS[1], "2024-01-05T09:30:00+08:00"),
    ]
    assert all(row["source_ref"] for row in events)
    assert [row["price"] for row in events] == ["108", "108", "109", "109"]


@pytest.mark.parametrize("listed,last,accepted", [
    ("2024-01-03", "2024-06-17", True),
    ("2024-01-04", "2024-06-17", False),
])
def test_execution_inputs_enforce_listing_by_trading_date(listed, last, accepted):
    scope = futures_scope()
    payload = scope.rules.to_dict()
    for row in payload["rules"]:
        if row["rule_id"].endswith(".contract_lifecycle.v1"):
            row["parameters"].update(listed_date=listed, last_trade_date=last)
    scope.rules = seal(payload, MinuteRuleSnapshotBundle)
    if accepted:
        require_minute_request_coverage(scope.rules, scope.calendar, instruments=(AG, IF), start_at=START, end_at=END)
        inputs = FuturesInputs(scope, (AG, IF), DAYS)
        assert inputs.contracts[AG]["listed_date"] == listed
        assert inputs.sessions[0]["start_at"].startswith("2024-01-02")
    else:
        with pytest.raises(ValueError, match="上市|最后交易"):
            require_minute_request_coverage(scope.rules, scope.calendar, instruments=(AG, IF), start_at=START, end_at=END)
        with pytest.raises(ValueError, match="上市至最后交易日"):
            FuturesInputs(scope, (AG, IF), DAYS)


@pytest.mark.parametrize("change", ["missing_next_session", "old_settlement_visibility", "future_margin", "missing_product"])
def test_actual_futures_input_gaps_are_rejected(change):
    scope = futures_scope()
    if change == "missing_next_session":
        payload = scope.calendar.to_dict()
        for row in payload["policies"]:
            row["trading_dates"] = list(DAYS)
        scope.calendar = seal(payload, SessionPolicyBundle)
    else:
        payload = scope.rules.to_dict()
        for row in payload["rules"]:
            if row["instrument_id"] != AG:
                continue
            if change == "old_settlement_visibility" and row["rule_id"].endswith(".settlement.v1"):
                row["parameters"]["settlement_availability_semantics"] = "session_close_event_not_supplier_timestamp"
            if change == "future_margin" and row["rule_id"].endswith(".margin.v1"):
                row["available_at"] = "2024-01-03T00:00:00+08:00"
            if change == "missing_product" and row["rule_id"].endswith(".contract_lifecycle.v1"):
                del row["parameters"]["product_code"]
        scope.rules = seal(payload, MinuteRuleSnapshotBundle)
    with pytest.raises(ValueError):
        inputs = FuturesInputs(scope, (AG, IF), DAYS)
        FuturesSettlementSource(NS(), {}, {}, inputs).for_header(DAYS[1])


def test_per_contract_price_scales_preserve_shared_wire_layout():
    at = datetime.fromisoformat("2024-01-03T09:31:00+08:00")
    rows = [dict(instrument=code, bar_start=at-timedelta(minutes=1), bar_end=at, available_time=at,
                 interval_minutes=1, completed=True, quality_status="pass", open=100.2, high=100.2,
                 low=100.2, close=100.2, volume=1) for code in (AG, IF)]
    batch = _convert_bar_batch(pa.RecordBatch.from_pylist(rows), (AG, IF), price_scales={AG: 2, IF: 1})
    assert batch["close_units"].to_pylist() == [10020, 1002]


def test_direct_minute_futures_schedule_uses_trading_day_for_midnight():
    from research_pipeline.runtime.lean.market_io import _research_sessions

    scope = futures_scope()
    calendar = FuturesCalendar(scope.calendar, (AG, IF))
    source = NS(scope=scope, futures_calendar=calendar, _symbols={AG, IF}, _research_symbols={AG, IF},
        plan=NS(start_at=datetime.fromisoformat("2024-01-02T20:59:00+08:00"),
                visible_end=datetime.fromisoformat("2024-01-04T15:00:00+08:00")))
    segments = list(_research_sessions(source))

    def covers(code, instant):
        end = datetime.fromisoformat(instant)
        return [str(day) for symbol, day, start, finish in segments if symbol == code and start < end <= finish]

    assert covers(AG, "2024-01-02T21:01:00+08:00") == [DAYS[0]]
    assert covers(AG, "2024-01-03T00:00:00+08:00") == [DAYS[0]]
    assert covers(AG, "2024-01-03T10:16:00+08:00") == []
    assert covers(AG, "2024-01-03T21:01:00+08:00") == [DAYS[1]]
    assert covers(IF, "2024-01-03T00:00:00+08:00") == []
    assert covers(IF, "2024-01-03T09:31:00+08:00") == [DAYS[0]]
