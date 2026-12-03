"""日线直接读取和下一交易日可见边界。"""
from datetime import date, datetime
import json
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest

from research_pipeline.runtime.lean import market_io as source
from research_pipeline.runtime.lean.market_io import FinancialDayReader, _BAR_DTYPE
from research_pipeline.runtime.lean.inputs import _convert_bar_batch


def test_daily_projection_uses_next_session_and_last_day_stays_unavailable(monkeypatch, tmp_path):
    days = ("2024-01-05", "2024-01-08")
    calls = []
    class Dataset:
        manifest = {"admitted_plan_hash": "plan"}

        def iter_batches(self, *, columns, filters, batch_size):
            calls.append((columns, filters))
            yield pa.record_batch({"code": ["000001.XSHE"], "date": [filters[0].value],
                "open": [10.0], "high": [12.0], "low": [9.0], "close": [11.0], "volume": [1000]})
    plan = SimpleNamespace(query=SimpleNamespace(adjustment="raw",
        field_ids=("code", "date", "open", "high", "low", "close", "volume"),
        universe=SimpleNamespace(instruments=("000001.XSHE",)),
        time_range=SimpleNamespace(start=date(2024, 1, 5), end=date(2024, 1, 8))),
        columns=tuple((name, name) for name in ("code", "date", "open", "high", "low", "close", "volume")),
        instrument_field="code", event_time_field="date", plan_hash="plan", to_dict=lambda: {"plan_hash": "plan"})
    monkeypatch.setattr(source, "_environment", lambda context: SimpleNamespace(admitted_plans={"prices": plan, "opens": plan}))
    monkeypatch.setattr(source, "_input_external_root", lambda *args: tmp_path)
    monkeypatch.setattr(source, "_cash_sessions", lambda *args: ({}, {
        day: dict(start_at=day+"T09:30:00+08:00", end_at=day+"T15:00:00+08:00",
            session_open_at=day+"T09:30:00+08:00", session_close_at=day+"T15:00:00+08:00")
        for day in days}))
    from research_pipeline.runtime.lean import native_data
    monkeypatch.setattr(native_data.DatasetArtifactRef, "from_dict", lambda raw: raw)
    monkeypatch.setattr(source, "ArtifactResolver", lambda *args, **kwargs: SimpleNamespace(resolve=lambda ref: Dataset()))
    context = SimpleNamespace(effective_resource_budget=SimpleNamespace(memory_bytes=1024**3))
    market = source.DailyMarketSource(context, {"references": {"prices": {}, "opens": {}}, "bundle_hash": "1"*64},
        None, ["000001.XSHE"], "prices", "opens")
    first = next(market.get_day(days[0]))
    assert first["available_time"][0].as_py() == datetime(2024, 1, 8, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
    converted = _convert_bar_batch(first, ["000001.XSHE"], frequency="1d")
    assert converted["available_time"][0].as_py() > converted["bar_end"][0].as_py()
    last = next(market.get_day(days[1]))
    assert _convert_bar_batch(last, ["000001.XSHE"], frequency="1d")["available_time"].null_count == 1
    assert [filters[0].value for _, filters in calls] == [date(2024, 1, 5), date(2024, 1, 5), date(2024, 1, 8), date(2024, 1, 8)]
    assert market.statistics == {"daily_queries": 4, "rows": 2, "open_rows": 2}
    assert not list(tmp_path.rglob("*.parquet"))
    early = first.set_column(first.schema.get_field_index("available_time"), "available_time", first["bar_end"])
    with pytest.raises(ValueError, match="可见时刻"):
        _convert_bar_batch(early, ["000001.XSHE"], frequency="1d")


def test_financial_day_hands_off_only_the_requested_day_in_integer_buffer(monkeypatch, tmp_path):
    import numpy as np
    from research_pipeline.domain import minute_scope_input

    day = "2024-01-08"
    zone = ZoneInfo("Asia/Shanghai")
    begin = datetime(2024, 1, 8, 9, 30, tzinfo=zone)
    finish = datetime(2024, 1, 8, 15, tzinfo=zone)
    other = "000002.XSHE"
    symbols = ["000001.XSHE", other]
    batch = pa.RecordBatch.from_pylist([
        dict(instrument=code, bar_start=begin, bar_end=finish, available_time=None,
             completed=True, quality_status="pass", interval_minutes=1440,
             open=price, high=price, low=price, close=price, volume=123)
        for code, price in zip(symbols, (10.005, 20.0))
    ]).set_column(3, "available_time", pa.nulls(2, type=pa.timestamp("us", tz="Asia/Shanghai")))
    calls = []

    def one_day(value):
        calls.append(value)
        yield batch

    monkeypatch.setattr(minute_scope_input, "load_minute_scope_calendar", lambda *args: None)
    monkeypatch.setattr(source.DailyMarketSource, "from_frozen", lambda *args: SimpleNamespace(get_day=one_day))
    manifest = tmp_path / "input.json"
    payload = dict(asset_class="cn_stock", dates=[day], frequency="1d", symbols=symbols, price_scale=2,
        financial_day=dict(scope_root=str(tmp_path), scope={}, market={}, memory_bytes=4096))
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    data, rules, settlements, bars_seconds, rules_seconds = FinancialDayReader(manifest).read(day)
    assert calls == [day]
    assert rules == settlements == []
    assert bars_seconds >= 0 and rules_seconds >= 0
    rows = np.frombuffer(data, dtype=_BAR_DTYPE)
    assert rows["instrument"].tolist() == [0, 1]
    assert rows["open_units"].tolist() == [1001, 2000]
    assert rows["bar_end"].tolist() == [int(finish.timestamp()) * 1_000_000] * 2
    payload["financial_day"]["memory_bytes"] = 512
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="单日行情超过"):
        FinancialDayReader(manifest).read(day)
