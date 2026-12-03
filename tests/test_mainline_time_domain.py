from __future__ import annotations

from datetime import date

import pytest

from research_pipeline.domain import DomainContractError, TimeContractError, TradingSessionCalendar
from research_pipeline.platform.errors import MainlineError, error_code_for_exception


def test_trading_calendar_validates_next_session_and_horizon() -> None:
    calendar = TradingSessionCalendar.build(
        ("2026-01-09", "2026-01-12", "2026-01-13", "2026-01-14")
    )
    assert calendar.next_session("2026-01-09") == date(2026, 1, 12)
    calendar.require_next_session("2026-01-09", "2026-01-12")
    calendar.require_horizon("2026-01-09", "2026-01-13", 2)

    with pytest.raises(TimeContractError, match="下一交易日"):
        calendar.require_next_session("2026-01-09", "2026-01-13")
    with pytest.raises(TimeContractError, match="horizon"):
        calendar.require_horizon("2026-01-09", "2026-01-14", 2)


def test_time_and_domain_errors_have_stable_codes() -> None:
    error = TimeContractError("fixture")
    assert isinstance(error, MainlineError)
    assert error_code_for_exception(error) == "time_contract_invalid"
    assert error_code_for_exception(DomainContractError("fixture")) == (
        "domain_contract_invalid"
    )
