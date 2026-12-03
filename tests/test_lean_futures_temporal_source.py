"""期货预读使用冻结会话时点，普通批量入口不能绕过时态选择。"""
from datetime import date, datetime
from types import SimpleNamespace

import pyarrow as pa
import pytest

from research_pipeline.runtime.lean.market_io import DailyMarketSource
from research_pipeline.runtime.lean.inputs import FuturesSettlementSource
from test_lean_futures_inputs import futures_scope
from test_session_close_temporal import current_catalog, admit


def test_minute_resampling_preserves_project_contract_policy_identities():
    from dataclasses import replace
    from research_pipeline.data_plane import build_minute_resample_plan
    from research_pipeline.data_plane.errors import QueryIRInvalidError
    from research_pipeline.runtime.adapters.minute_io import _session_instruments
    from test_minute_resampling import _scan_plan

    calendar = futures_scope().calendar
    instruments = tuple(sorted({item.instrument.instrument_id for item in calendar.policies}))
    scan = replace(_scan_plan("cn_future", instruments[0],
        "2024-01-02T21:00:00+08:00", "2024-01-05T15:01:00+08:00",
        "2024-01-05T15:01:00+08:00"), instruments=instruments)
    assert all(item.policy_id != scan.minute_session_policy_ref for item in calendar.policies)
    plan = build_minute_resample_plan(scan, interval_minutes=1, session_bundle=calendar,
        instruments=_session_instruments(scan, calendar))
    assert plan.session_policy_bundle_hash == calendar.bundle_hash
    assert plan.policy_revision is None
    assert plan._session_bundle is calendar
    with pytest.raises(QueryIRInvalidError, match="同一分钟能力"):
        build_minute_resample_plan(replace(scan, minute_capability_manifest_hash="0" * 64),
            interval_minutes=1, session_bundle=calendar,
            instruments=_session_instruments(scan, calendar))


@pytest.mark.parametrize("kind,expected", [
    ("open", "2024-01-02T21:00:00+08:00"),
    ("daily", "2024-01-03T21:00:00+08:00"),
])
def test_daily_reader_binds_contract_visibility(current_catalog, kind, expected):
    plan = admit(current_catalog, futures_scope().calendar, kind)
    calls = []
    def read(**kwargs):
        calls.append(kwargs)
        return iter(())
    market = object.__new__(DailyMarketSource)
    market.futures_calendar = SimpleNamespace(by_key={("AG2406.XSGE", date(2024, 1, 3)): None})
    dataset = SimpleNamespace(iter_batches_at=read)
    assert list(market._read_batches(dataset, plan, date(2024, 1, 3), plan.query.field_ids)) == []
    assert calls[0]["consumer_time"] == datetime.fromisoformat(expected)
    assert calls[0]["plan"] is plan
    assert calls[0]["filters"][0].value == date(2024, 1, 3)


def test_settlement_reader_binds_next_session_and_reads_day_once(current_catalog):
    plan = admit(current_catalog, futures_scope().calendar, "settlement")
    fields = plan.query.field_ids
    calls = []
    day = date(2024, 1, 3)
    def read(**kwargs):
        calls.append(kwargs)
        return iter((pa.record_batch({fields[0]: [day], fields[1]: ["AG2406.XSGE"], fields[2]: [6021.0]}),))
    source = object.__new__(FuturesSettlementSource)
    source.plan = plan
    source.dataset = SimpleNamespace(iter_batches_at=read)
    source.columns = dict(zip(("date", "code", "settle_price"), fields))
    source._read, source._cache = set(), {}
    source.source_ref = "settlement"
    source.inputs = SimpleNamespace(contracts={"AG2406.XSGE": {}},
        _settlements={("AG2406.XSGE", day): datetime.fromisoformat("2024-01-03T21:00:00+08:00")},
        settlement=lambda *args, **kwargs: (args, kwargs))
    source._read_day(day)
    source._read_day(day)
    assert len(calls) == 1
    assert calls[0]["consumer_time"] == datetime.fromisoformat("2024-01-03T21:00:00+08:00")
    assert source._cache["AG2406.XSGE", day][1]["available_at"] == calls[0]["consumer_time"]


def test_readers_use_only_contracts_with_a_session_on_the_requested_day():
    from research_pipeline.data_plane.temporal import SessionCloseSelection

    day = date(2024, 1, 22)
    old, new = "IF2401.CCFX", "IF2403.CCFX"
    available = datetime.fromisoformat("2024-01-23T09:30:00+08:00")
    binding = SimpleNamespace(session_date_field="date", facts=(
        SimpleNamespace(instrument_id=new, session_date=day, completed_at=available),))
    binding.completion_time = lambda code, value: SessionCloseSelection.completion_time(binding, code, value)
    plan = SimpleNamespace(event_time_field="date", instrument_field="code",
        temporal_selection=SimpleNamespace(requires_consumer_binding=True), session_close_binding=binding,
        query=SimpleNamespace(universe=SimpleNamespace(instruments=(old, new))))
    calls = []
    dataset = SimpleNamespace(iter_batches_at=lambda **kwargs: calls.append(kwargs) or iter(()))
    market = object.__new__(DailyMarketSource)
    market.futures_calendar = SimpleNamespace(by_key={(new, day): None})
    assert list(market._read_batches(dataset, plan, day, ("date", "code"))) == []
    assert calls[-1]["consumer_time"] == available
    assert calls[-1]["filters"][1].value == (new,)
    source = object.__new__(FuturesSettlementSource)
    source.plan, source.dataset = plan, dataset
    source._read, source._cache = set(), {}
    source.columns = dict(date="date", code="code", settle_price="settle_price")
    source.inputs = SimpleNamespace(contracts={old: {}, new: {}}, _settlements={(new, day): available})
    source._read_day(day)
    assert calls[-1]["consumer_time"] == available
    assert calls[-1]["filters"][1].value == (new,)
    assert list(market._read_batches(dataset, plan, date(2024, 1, 23), ("date",))) == []
    assert len(calls) == 2


def test_futures_day_reads_select_each_contract_at_its_own_visibility():
    day = date(2024, 1, 3)
    codes = ("AG2406.XSGE", "IF2401.CCFX")
    available = dict(zip(codes, map(datetime.fromisoformat, (
        "2024-01-03T21:00:00+08:00", "2024-01-04T09:30:00+08:00"))))
    plan = SimpleNamespace(event_time_field="date", instrument_field="code",
        temporal_selection=SimpleNamespace(requires_consumer_binding=True),
        session_close_binding=SimpleNamespace(completion_time=lambda code, _: available[code]),
        query=SimpleNamespace(universe=SimpleNamespace(instruments=codes)))
    calls = []
    dataset = SimpleNamespace(iter_batches_at=lambda **options: calls.append(options) or iter(()))
    market = object.__new__(DailyMarketSource)
    market.futures_calendar = SimpleNamespace(by_key=dict.fromkeys((code, day) for code in codes))
    assert list(market._read_batches(dataset, plan, day, ("date", "code"))) == []
    expected = [(available[code], (code,)) for code in codes]
    assert [(call["consumer_time"], call["filters"][1].value) for call in calls] == expected
    calls.clear()
    settlement = object.__new__(FuturesSettlementSource)
    settlement.plan, settlement.dataset = plan, dataset
    settlement.columns = dict(date="date", code="code", settle_price="settle_price")
    settlement._read, settlement._cache = set(), {}
    settlement.inputs = SimpleNamespace(contracts=dict.fromkeys(codes),
        _settlements={(code, day): available[code] for code in codes})
    settlement._read_day(day)
    assert [(call["consumer_time"], call["filters"][1].value) for call in calls] == expected
