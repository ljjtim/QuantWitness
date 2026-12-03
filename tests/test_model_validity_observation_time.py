"""前收盘观察时间与后续决策会话的生产切分。"""
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from research_pipeline.research.validation import build_walk_forward


def _samples():
    rows = []
    for day in range(2, 15):
        def at(value, hour):
            return datetime(2020, 1, value, hour, 30, tzinfo=timezone.utc)
        rows.append({"sample_id": f"s{day}", "entity_id": "A",
            "observation_session": date(2020, 1, day), "observation_time": at(day - 1, 15),
            "decision_time": at(day, 9), "label_available_time": at(day + 1, 8),
            "label_start": at(day, 10), "label_end": at(day, 15)})
    return pd.DataFrame(rows)


def _split(frame, *, expanding):
    calendar = [date(2020, 1, day) for day in range(1, 18)
        if date(2020, 1, day) <= frame.observation_time.max().date()]
    return build_walk_forward(frame, calendar=calendar, train_sessions=3,
        validation_sessions=2, test_sessions=2, step_sessions=2,
        embargo_sessions=1, expanding=expanding)


@pytest.mark.parametrize("expanding", [True, False], ids=["expanding", "rolling"])
def test_previous_close_observation_matches_runtime_split(expanding):
    frame = _samples()
    result = _split(frame, expanding=expanding)
    assert len(result.folds) == 3
    first, last = result.folds[0], result.folds[-1]
    assert set(first.train_ids) == {"s2", "s3", "s4"}
    assert set(first.validation_ids) == {"s5", "s6"}
    assert set(first.embargoed_ids) == {"s7"}
    assert set(first.test_ids) == {"s8", "s9"}
    assert set(last.train_ids) == ({f"s{day}" for day in range(2, 9)}
        if expanding else {"s6", "s7", "s8"})
    assert set(last.test_ids) == {"s12", "s13"}
    assert all(row.observation_session > row.observation_time.date()
        for row in frame.itertuples())


@pytest.mark.parametrize("expanding", [True, False], ids=["expanding", "rolling"])
def test_session_grouping_cannot_replace_observation_split(expanding):
    frame = _samples()
    observed = _split(frame, expanding=expanding)
    frame["observation_time"] = pd.to_datetime(frame["observation_session"], utc=True)
    shifted = _split(frame, expanding=expanding)
    assert len(shifted.folds) == 4
    assert observed.manifest_hash != shifted.manifest_hash
