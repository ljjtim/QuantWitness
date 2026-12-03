"""期货夜盘时段保留独立交易日。"""
from datetime import date, datetime
from zoneinfo import ZoneInfo

from research_pipeline.domain import SessionSegment, TradingSession


TZ = ZoneInfo("Asia/Shanghai")


def _dt(day: int, hour: int) -> datetime:
    return datetime(2026, 1, day, hour, tzinfo=TZ)


def test_night_segment_has_explicit_trading_date() -> None:
    segment = SessionSegment("night", _dt(4, 21), _dt(4, 23), date(2026, 1, 5), "night")
    session = TradingSession("rb-20260105", "cn_future", date(2026, 1, 5), (segment,), "xsge_calendar_v1")
    assert session.segments[0].starts_at.date() == date(2026, 1, 4)
    assert session.trading_date == date(2026, 1, 5)
    assert len(session.session_hash) == 64
