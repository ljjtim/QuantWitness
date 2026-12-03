"""现货分钟按冻结的逐日证券范围交付，保留时段与PIT检查。"""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.domain import SessionPolicyBundle
from research_pipeline.data_plane import build_minute_partitioned_dataset, MinuteSourcePartition
from research_pipeline.data_plane.errors import SnapshotIntegrityError
from research_pipeline.platform.canonical import typed_canonical_hash
from research_pipeline.runtime.lean import market_io as source
from test_minute_project_scope import CODE, OTHER, START, END, project_inputs, seal
from test_minute_resampling import _scan_plan, _source_schema


def market(tmp_path, monkeypatch, *, as_of=None, symbols=(CODE, OTHER)):
    calendar, _ = project_inputs()
    payload = calendar.to_dict()
    payload["policies"][0]["trading_dates"] = ["2024-01-08"]
    payload["policies"][1]["trading_dates"] = ["2024-01-09"]
    calendar = seal(payload, SessionPolicyBundle)
    plan = _scan_plan("cn_stock", CODE, START.isoformat(), END.isoformat(), END.isoformat())
    path = tmp_path / plan.partitions[0].relative_path
    path.parent.mkdir(parents=True)
    schema = _source_schema()
    rows = [dict(code=code, dt=datetime.fromisoformat(day + "T09:31:00"),
                 open=10., high=10., low=10., close=10., volume=100., money=1000., avg=10.)
            for code, day in sorted(((CODE, "2024-01-08"), (OTHER, "2024-01-09")))]
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=1)
    stat = path.stat()
    partition = MinuteSourcePartition(path.relative_to(tmp_path).as_posix(), stat.st_size, stat.st_mtime_ns,
                                      len(rows), len(rows), typed_canonical_hash(str(schema)))
    plan = replace(plan, instruments=(CODE, OTHER), partitions=(partition,), as_of=as_of or plan.as_of)
    dataset = build_minute_partitioned_dataset(plan)
    monkeypatch.setattr(source, "_minute_scan_plan_from_environment", lambda *args: plan)
    monkeypatch.setattr(source, "_minute_root", lambda *args: tmp_path)
    context = NS(effective_resource_budget=NS(memory_bytes=128 * 1024**2))
    result = source.MinuteMarketSource(context,
        dict(interval_minutes=1, partitioned_dataset=dataset.to_dict(), request_id="minute",
             source_snapshot_hash=dataset.reference_id),
        NS(calendar=calendar), symbols)
    return result, path


def test_minute_projection_preserves_distinct_research_and_execution_domains(tmp_path, monkeypatch):
    value, path = market(tmp_path, monkeypatch, symbols=(CODE,))
    assert value.dates == ("2024-01-08",)
    manifest = value.native_minute_manifest()
    assert value.native_minute_manifest() is manifest
    partition, = manifest["partitions"]
    assert partition["path"] == str(path)
    assert partition["groups"] == [0, 1]
    schedules = manifest["schedules"]
    assert [(code, day.isoformat()) for group in schedules["groups"]
            for code in group["symbols"] for day in sorted({
                row[0] for start, end in group["ranges"] for row in schedules["segments"][start:end]
            })] == [
                (CODE, "2024-01-08"), (OTHER, "2024-01-09")]
    assert not value.statistics


def test_minute_projection_prunes_row_groups_at_visible_cutoff(tmp_path, monkeypatch):
    cutoff = datetime.fromisoformat("2024-01-08T09:31:00+08:00")
    value, _ = market(tmp_path, monkeypatch, as_of=cutoff)
    assert value.dates == ("2024-01-08",)
    partition, = value.native_minute_manifest()["partitions"]
    assert partition["groups"] == [0]
    assert datetime.fromisoformat(partition["end_at"]) == cutoff + timedelta(microseconds=1)


def test_minute_projection_rejects_changed_frozen_file(tmp_path, monkeypatch):
    value, path = market(tmp_path, monkeypatch)
    with path.open("ab") as output:
        output.write(b"modified")
    with pytest.raises((SnapshotIntegrityError, pa.ArrowInvalid)):
        value.native_minute_manifest()


@pytest.mark.parametrize("at_end", [True, False])
def test_terminal_observation_excludes_end_but_includes_asof(tmp_path, monkeypatch, at_end):
    as_of = END if at_end else END - timedelta(hours=1)
    value, _ = market(tmp_path, monkeypatch, as_of=as_of)
    assert value.clock_end == min(value.plan.end_at, value.plan.as_of)
    assert value.terminal_clock_end == (value.plan.end_at - timedelta(microseconds=1) if at_end else as_of)
    if at_end:
        assert value.terminal_clock_end < value.plan.end_at
    else:
        assert value.terminal_clock_end == value.plan.as_of


@pytest.mark.parametrize("asof_inclusive", [False, True])
@pytest.mark.parametrize("utc_offset", [False, True])
def test_delisting_midnight_is_excluded_by_end_and_included_by_asof(tmp_path, monkeypatch, asof_inclusive, utc_offset):
    boundary = datetime.fromisoformat("2024-01-09T00:00:00+08:00")
    original = _scan_plan
    def plan(*args):
        return replace(original(*args), end_at=boundary + timedelta(microseconds=asof_inclusive))
    monkeypatch.setitem(globals(), "_scan_plan", plan)
    as_of = boundary.astimezone(timezone.utc) if utc_offset else boundary
    value, _ = market(tmp_path, monkeypatch, as_of=as_of)
    lifecycle = {code: dict(delisted_date="2024-01-08", available_at=boundary.isoformat(),
                           source_ref="all_stocks:" + code) for code in (CODE, OTHER)}
    terminal = source.terminal_observation_at(value, lifecycle, (CODE, OTHER))
    assert (datetime.fromisoformat(terminal) if terminal is not None else None) == (as_of if asof_inclusive else None)


def test_cash_window_retains_real_session_and_intraday_request_boundaries():
    calendar, _ = project_inputs()
    start = datetime.fromisoformat('2024-01-08T13:00:00+08:00')
    end = datetime.fromisoformat('2024-01-08T14:00:00+08:00')
    members, windows = source._cash_sessions(NS(calendar=calendar), (CODE,), start, end)
    assert members['2024-01-08'].to_pylist() == [CODE]
    assert windows == {'2024-01-08': dict(start_at=start.isoformat(), end_at=end.isoformat(),
        session_open_at='2024-01-08T09:30:00+08:00', session_close_at='2024-01-08T15:00:00+08:00')}


def test_opening_cutoff_keeps_account_event_clock_without_completed_bar():
    calendar, _ = project_inputs()
    from datetime import timedelta
    members, windows = source._cash_sessions(NS(calendar=calendar), (CODE,), START,
        START + timedelta(microseconds=1), clock_end=START)
    assert members['2024-01-08'].to_pylist() == [CODE]
    assert windows['2024-01-08']['start_at'] == windows['2024-01-08']['end_at'] == START.isoformat()


def test_shared_minute_segments_preserve_skipped_days_and_exceptions():
    from research_pipeline.runtime.lean.market_io import _encode_schedules, _schedule_segment_windows

    def segment(day, start, end):
        return (datetime.fromisoformat(day).date(),
                datetime.fromisoformat(f"{day}T{start}+08:00"),
                datetime.fromisoformat(f"{day}T{end}+08:00"))

    first = segment("2024-01-08", "09:30", "11:30")
    next_day = segment("2024-01-09", "09:30", "11:30")
    exception = segment("2024-01-09", "09:30", "10:30")
    last = segment("2024-01-10", "09:30", "11:30")
    expected = {(first, next_day, last): ["A"], (first, last): ["B"],
                (exception, last): ["C"], (): ["D"]}
    encoded = _encode_schedules(expected)
    assert len(encoded["segments"]) == 4
    segments = list(_schedule_segment_windows(encoded))
    assert {tuple(row for start, end in group["ranges"] for row in segments[start:end]):
            group["symbols"] for group in encoded["groups"]} == expected
