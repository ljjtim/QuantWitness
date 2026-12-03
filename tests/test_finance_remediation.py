from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from research_pipeline.research.minute_operators import IntradayLabelStream
from research_pipeline.research.statistics import MinuteLabelReturn, derive_minute_overlap_floors


def _dt(day, hour, minute):
    return datetime(2024, 1, day, hour, minute, tzinfo=ZoneInfo("Asia/Shanghai"))


@pytest.mark.parametrize('entry_event,exit_event', [('next_bar_open','bar_close'), ('bar_close','bar_close'), ('next_bar_open','next_bar_open')])
def test_label_economic_intervals_cover_lunch_and_known_entry(entry_event, exit_event):
    stream = IntradayLabelStream(entry_event=entry_event, exit_event=exit_event, horizon_bars=1, overlap=True, adjustment_mode='none', asset_class='cn_stock', interval_minutes=1)
    times = [_dt(3,11,30), _dt(3,13,1), _dt(3,13,2), _dt(4,9,31)]
    rows = []
    for i, end in enumerate(times):
        row = dict(instrument='600000.XSHG', bar_start=end-timedelta(minutes=1), bar_end=end, available_time=end, completed=True, quality_status='pass', source_snapshot_hash='a'*64, open=100+i, close=101+i)
        result = stream.consume(row)
        if result is not None:
            rows.append(result)
    observations = []
    for i,row in enumerate(rows):
        entry_index = i + (entry_event == 'next_bar_open')
        exit_index = entry_index + 1
        expected_start = times[entry_index] - (timedelta(minutes=1) if entry_event != 'bar_close' else timedelta())
        expected_end = times[exit_index] - (timedelta(minutes=1) if exit_event != 'bar_close' else timedelta())
        assert row['label_start'] == expected_start
        assert row['label_end'] == expected_end
        assert row['first_actual_observation_time'] > row['decision_time']
        observation = MinuteLabelReturn('c', str(i), int(row['decision_time'].timestamp()*1e9), int(expected_start.timestamp()*1e9), int(expected_end.timestamp()*1e9), row['future_return'])
        assert MinuteLabelReturn.from_dict(observation.to_dict()) == observation
        observations.append(observation)
    floors = derive_minute_overlap_floors(observations)
    assert floors[1] == max(item.exit_at_ns-item.entry_at_ns for item in observations)
    assert floors[0] == (1 if entry_event == "next_bar_open" and exit_event == "bar_close" else 0)
