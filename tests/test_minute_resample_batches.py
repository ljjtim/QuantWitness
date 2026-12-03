"""分钟源合批的有界交付、跨块聚合及历史可见性。"""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta

import pyarrow as pa
import pytest

from research_pipeline.data_plane import MinuteResampleBudget, MinuteResampleStream, build_minute_resample_plan
from research_pipeline.data_plane.errors import ProviderExecutionError
from research_pipeline.domain import SessionPolicyBundle
from tests.test_minute_project_scope import project_inputs, seal
from tests.test_minute_resampling import _scan_plan, _session_rows, _source_schema


@pytest.fixture(scope="module")
def large_source():
    codes = tuple(f"{index:06d}.XSHE" for index in range(2, 142))
    bundle, _ = project_inputs(codes)
    instruments = tuple(policy.instrument for policy in bundle.policies)
    template = _session_rows("cn_index")[0]
    rows = []
    for policy in bundle.policies:
        for day in policy.trading_dates:
            session = policy.build_session(day, scope_binding_hash=bundle.capability_binding_hash)
            for segment in session.segments:
                for minute in range(1, 121):
                    rows.append(dict(template, code=policy.instrument.instrument_id,
                                     dt=(segment.starts_at + timedelta(minutes=minute)).replace(tzinfo=None)))
    rows.sort(key=lambda row: (row["code"], row["dt"]))
    scan = _scan_plan("cn_stock", codes[0], "2024-01-08T09:31:00+08:00",
                      "2024-01-09T15:01:00+08:00", "2024-01-09T15:00:00+08:00")
    scan = replace(scan, instruments=codes)
    plan = build_minute_resample_plan(scan, interval_minutes=1, session_bundle=bundle,
                                     instruments=instruments, budget=MinuteResampleBudget(output_batch_rows=4096))
    return rows, plan


class Source:
    source_identity = "a" * 64

    def __init__(self, rows, batch_rows):
        self.table = pa.Table.from_pylist(rows, schema=_source_schema())
        self.batch_rows = batch_rows
        self.read_rows = 0
        self.opens = 0

    def __iter__(self):
        self.opens += 1
        for batch in self.table.to_batches(max_chunksize=self.batch_rows):
            self.read_rows += batch.num_rows
            yield batch


def test_small_source_batches_are_coalesced_once_and_stay_bounded(large_source, monkeypatch):
    rows, plan = large_source
    reference = MinuteResampleStream(Source(rows, 100_000), plan=plan)
    monkeypatch.setattr(reference, "_one_minute_batches", reference._aggregated_batches)
    expected = pa.Table.from_batches(list(reference))
    for batch_rows in (257, 100_000):
        source = Source(rows, batch_rows)
        stream = MinuteResampleStream(source, plan=plan)
        sizes = []
        normalize = stream._one_minute_table
        def counted(table, previous_key):
            sizes.append(table.num_rows)
            return normalize(table, previous_key)
        monkeypatch.setattr(stream, "_one_minute_table", counted)
        batches = list(stream)
        assert pa.Table.from_batches(batches).equals(expected)
        assert sizes == [65_536, len(rows) - 65_536 + 1, 1]
        assert max(batch.num_rows for batch in batches) <= plan.budget.output_batch_rows
        assert all(batch.get_total_buffer_size() <= 2 * batch.nbytes for batch in batches)
        assert source.opens == 1 and source.read_rows == len(rows)
        assert stream.manifest == reference.manifest


def test_unaligned_row_after_coalesced_boundary_keeps_pending_bucket(large_source, monkeypatch):
    rows, plan = large_source
    rows = list(rows)
    previous = rows[65_535]
    rows.insert(65_536, dict(previous, dt=previous["dt"] + timedelta(seconds=30)))
    reference = MinuteResampleStream(Source(rows, 257), plan=plan)
    monkeypatch.setattr(reference, "_one_minute_batches", reference._aggregated_batches)
    expected = pa.Table.from_batches(list(reference))
    stream = MinuteResampleStream(Source(rows, 257), plan=plan)
    assert pa.Table.from_batches(list(stream)).equals(expected)
    assert stream.manifest == reference.manifest


@pytest.mark.parametrize("seconds", [0, -60])
def test_coalesced_boundary_rejects_duplicate_or_reversed_time(large_source, seconds):
    rows, plan = large_source
    rows = list(rows)
    previous = rows[65_535]
    rows[65_536] = dict(previous, dt=previous["dt"] + timedelta(seconds=seconds))
    with pytest.raises(ProviderExecutionError, match="严格递增且不得重复"):
        list(MinuteResampleStream(Source(rows, 257), plan=plan))


@pytest.mark.parametrize("available_at,second_revision", [
    ("2024-01-08T12:00:00+08:00", 2),
    ("2024-01-10T00:00:00+08:00", 1),
])
def test_coalescing_keeps_instrument_day_and_visible_revision(available_at, second_revision, monkeypatch):
    codes = ("000002.XSHE", "000003.XSHE")
    bundle, _ = project_inputs(codes)
    instruments = tuple(policy.instrument for policy in bundle.policies)
    payload = bundle.to_dict()
    for policy in bundle.policies:
        later = deepcopy(policy.to_dict())
        later.update(revision=2, previous_policy_hash=policy.policy_hash, available_at=available_at)
        for segment in later["segments"]:
            if segment["end_time"] == "15:00:00":
                segment["end_time"] = "14:30:00"
        payload["policies"].append(later)
    bundle = seal(payload, SessionPolicyBundle)
    scan = _scan_plan("cn_stock", codes[0], "2024-01-08T09:31:00+08:00",
                      "2024-01-09T15:01:00+08:00", "2024-01-09T15:00:00+08:00")
    scan = replace(scan, instruments=codes)
    plan = build_minute_resample_plan(scan, interval_minutes=1, session_bundle=bundle, instruments=instruments)
    template = _session_rows("cn_index")[0]
    rows = [dict(template, code=code, dt=datetime.fromisoformat(at)) for code in codes for at in (
        "2024-01-08T09:31:00", "2024-01-08T14:59:00",
        "2024-01-09T09:31:00", "2024-01-09T14:29:00")]
    reference = MinuteResampleStream(Source(rows, 1), plan=plan)
    monkeypatch.setattr(reference, "_one_minute_batches", reference._aggregated_batches)
    expected = pa.Table.from_batches(list(reference))
    stream = MinuteResampleStream(Source(rows, 1), plan=plan)
    actual = pa.Table.from_batches(list(stream))
    assert actual.equals(expected)
    assert stream.manifest == reference.manifest
    columns = tuple(name for name in expected.column_names if name != "session_hash")
    projected = MinuteResampleStream(Source(rows, 1), plan=plan, columns=columns)
    assert pa.Table.from_batches(list(projected)).equals(expected.select(columns))
    for row in actual.to_pylist():
        revision = 1 if row["trading_date"].day == 8 else second_revision
        assert f"@{revision}:{row['code']}:" in row["session_id"]
    if second_revision == 2:
        rows[-1] = dict(rows[-1], dt=datetime(2024, 1, 9, 14, 31))
        for projection in (None, columns):
            with pytest.raises(ProviderExecutionError, match="批准 session"):
                list(MinuteResampleStream(Source(rows, 1), plan=plan, columns=projection))


@pytest.mark.parametrize("unaligned", [False, True])
def test_projected_resampling_preserves_rows_without_unused_session_hash(large_source, monkeypatch, unaligned):
    from research_pipeline.domain.sessions import TradingSession
    from research_pipeline.domain.session_calendar import SessionPolicyRevision
    rows, plan = large_source
    rows = list(rows[:300])
    if unaligned:
        rows.insert(1, dict(rows[0], dt=rows[0]["dt"] + timedelta(seconds=30)))
    reference = MinuteResampleStream(Source(rows, 37), plan=plan)
    expected = pa.Table.from_batches(list(reference))
    columns = tuple(name for name in expected.column_names if name != "session_hash")
    def unused(_):
        raise AssertionError("未消费的会话摘要不应计算")
    monkeypatch.setattr(TradingSession, "session_hash", property(unused))
    monkeypatch.setattr(SessionPolicyRevision, "policy_hash", property(unused))
    monkeypatch.setattr(SessionPolicyRevision, "build_session", unused)
    projected = MinuteResampleStream(Source(rows, 37), plan=plan, columns=columns)
    assert pa.Table.from_batches(list(projected)).equals(expected.select(columns))
    assert projected.manifest.output_rows == reference.manifest.output_rows


def test_price_projection_keeps_internal_status_accounting(large_source):
    rows, plan = large_source
    reference = MinuteResampleStream(Source(rows[:300], 37), plan=plan)
    expected = pa.Table.from_batches(list(reference))
    projected = MinuteResampleStream(Source(rows[:300], 37), plan=plan, columns=("code", "dt", "close"))
    assert pa.Table.from_batches(list(projected)).equals(expected.select(["code", "dt", "close"]))
    assert projected.manifest.status_counts == reference.manifest.status_counts


@pytest.mark.parametrize("field,value,message", [
    ("avg", float("nan"), "有限数"),
    ("money", -1.0, "不能为负"),
    ("high", 0.0, "下界|上界"),
    ("volume", None, "必须是数值"),
])
def test_projection_validates_source_columns_not_requested(large_source, field, value, message):
    rows, plan = large_source
    rows = [dict(row) for row in rows[:2]]
    rows[0][field] = value
    stream = MinuteResampleStream(Source(rows, 1), plan=plan, columns=("code", "dt", "close"))
    with pytest.raises(ProviderExecutionError, match=message):
        list(stream)


def test_projection_constructs_only_requested_columns_and_internal_status(large_source):
    rows, plan = large_source
    stream = MinuteResampleStream(Source(rows[:300], 37), plan=plan,
                                  columns=("close", "dt"))
    assert stream._schema.names == ["dt", "close", "bar_status"]
    batches = list(stream)
    assert all(batch.schema.names == ["close", "dt"] for batch in batches)
    assert sum(dict(stream.manifest.status_counts).values()) == stream.manifest.output_rows


def test_manifest_hashes_are_lazy_and_cached_after_complete_consumption(large_source, monkeypatch):
    from research_pipeline.data_plane.minute_resampling import MinuteResampleManifest, MinuteResamplePlan
    from research_pipeline.platform import typed_canonical_hash

    rows, plan = large_source
    expected_plan_hash = plan.plan_hash
    expected_semantics_hash = plan.artifact_semantics_hash
    calls = []
    for name in ("plan_hash", "artifact_semantics_hash"):
        getter = getattr(MinuteResamplePlan, name).fget
        def counted(self, *, name=name, getter=getter):
            calls.append(name)
            return getter(self)
        monkeypatch.setattr(MinuteResamplePlan, name, property(counted))
    source = Source(rows[:300], 37)
    stream = MinuteResampleStream(source, plan=plan, columns=("code", "dt", "close"))
    batches = list(stream)
    assert stream.closed and calls == []
    source.source_identity = "b" * 64
    stream.close()
    manifest = stream.manifest
    assert manifest == MinuteResampleManifest(
        expected_plan_hash, expected_semantics_hash, "a" * 64,
        typed_canonical_hash(str(stream.schema)),
        sum(batch.num_rows for batch in batches), len(batches),
        tuple(sorted(stream._statuses.items())),
    )
    assert calls == ["plan_hash", "artifact_semantics_hash"]
    assert stream.manifest is manifest
    assert calls == ["plan_hash", "artifact_semantics_hash"]


@pytest.mark.parametrize("stage", ["unstarted", "partial", "last_batch"])
def test_early_close_never_exposes_manifest(large_source, stage):
    rows, plan = large_source
    source = Source(rows[:300], 37)
    closes = []
    source.close = lambda: closes.append(True)
    plan = replace(plan, budget=MinuteResampleBudget(output_batch_rows=100))
    stream = MinuteResampleStream(source, plan=plan)
    with pytest.raises(ProviderExecutionError, match="尚未完整消费"):
        _ = stream.manifest
    if stage != "unstarted":
        next(stream)
    if stage == "last_batch":
        next(stream)
        next(stream)
    stream.close()
    stream.close()
    assert closes == [True]
    assert list(stream) == []
    with pytest.raises(ProviderExecutionError, match="尚未完整消费"):
        _ = stream.manifest


def test_failed_source_validation_never_exposes_manifest(large_source):
    rows, plan = large_source
    source = Source([dict(rows[0], volume=-1.0)], 1)
    stream = MinuteResampleStream(source, plan=plan)
    with pytest.raises(ProviderExecutionError, match="不能为负"):
        list(stream)
    assert stream.closed
    with pytest.raises(ProviderExecutionError, match="尚未完整消费"):
        _ = stream.manifest


def test_consumption_still_validates_source_identity_without_manifest_access(large_source):
    rows, plan = large_source
    source = Source(rows[:2], 1)
    source.source_identity = ""
    stream = MinuteResampleStream(source, plan=plan)
    with pytest.raises(ProviderExecutionError, match="已有来源身份"):
        list(stream)
    assert stream.closed
    with pytest.raises(ProviderExecutionError, match="尚未完整消费"):
        _ = stream.manifest


def test_empty_complete_stream_has_manifest(large_source):
    _, plan = large_source
    stream = MinuteResampleStream(Source([], 1), plan=plan)
    assert list(stream) == []
    assert stream.closed
    assert stream.manifest.output_rows == 0
    assert stream.manifest.output_batches == 0
    assert stream.manifest.status_counts == ()
