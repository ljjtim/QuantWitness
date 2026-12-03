"""日输入的操作计数、可见时间及多合约日界；仅写合成Parquet。"""
from collections import Counter
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import json
from types import SimpleNamespace as NS

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.domain import InstrumentKey, PortfolioTarget
from research_pipeline.domain.trading import PortfolioTargetEntry
from research_pipeline.runtime import portfolio_target_inputs as targets
from research_pipeline.runtime.lean import inputs as futures
from test_lean_futures_inputs import AG, IF, DAYS, futures_scope, seal
from research_pipeline.domain import MinuteRuleSnapshotBundle, SessionPolicyBundle


ZONE = timezone(timedelta(hours=8))
A = InstrumentKey("600000.XSHG", "cn_stock", "XSHG", "CNY", "stock")
B = InstrumentKey("000001.XSHE", "cn_stock", "XSHE", "CNY", "stock")


def target_row(day, *, weight=0.5):
    decision = datetime.combine(day - timedelta(days=1), datetime.min.time(), ZONE)
    target = PortfolioTarget(decision_time=decision, target_type="weight",
        entries=(PortfolioTargetEntry(A, "weight", weight),) if weight else (),
        base_currency="CNY", cash_weight=1-weight, short_allowed=False,
        leverage_limit=1., source_hashes=("d" * 64,))
    return dict(decision_time=decision,
        order_time=datetime.combine(day, datetime.min.time(), ZONE).replace(hour=9, minute=30),
        target_json=json.dumps(target.to_dict()))


def target_context(tmp_path, monkeypatch, groups):
    files = []
    for index, rows in enumerate(groups):
        path = tmp_path / "targets" / f"part-{index:03d}.parquet"
        path.parent.mkdir(exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), path, row_group_size=2)
        files.append(path.relative_to(tmp_path).as_posix())
    monkeypatch.setattr(targets, "_input_external_root", lambda *args: tmp_path)
    context = NS(inputs={"targets": NS(external_commit=NS(
        artifact_type="research.portfolio-targets.v1", files=tuple(files)))},
        effective_resource_budget=NS(memory_bytes=1024 * 1024))
    return context


@pytest.mark.parametrize("count", [8, 16, 32])
def test_portfolio_daily_payload_is_read_once_with_same_signals(tmp_path, monkeypatch, count):
    days = [date(2024, 1, 2) + timedelta(days=index) for index in range(count)]
    rows = [target_row(day, weight=0.5 if index % 2 else 0) for index, day in enumerate(days)]
    context = target_context(tmp_path, monkeypatch, (rows[:3], rows[3:]))
    original = pq.ParquetFile
    reads, opens = Counter(), Counter()

    class CountedFile:
        def __init__(self, path):
            self.file = original(path)
            opens["files"] += 1

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.file.close()

        def iter_batches(self, *, columns, **kwargs):
            for batch in self.file.iter_batches(columns=columns, **kwargs):
                reads[tuple(columns)] += batch.num_rows
                yield batch

    monkeypatch.setattr(pq, "ParquetFile", CountedFile)
    reader = targets.PortfolioTargetReader(context)
    try:
        for index, day in enumerate(days):
            signals = list(targets.portfolio_target_rows(context, instruments=(A, B), day=day, reader=reader))
            assert [(item["entity_id"], item["weight_ppb"]) for item in signals] == [
                (B.instrument_id, 0), (A.instrument_id, 500000000 if index % 2 else 0)]
            assert all(item["decision_time"] == rows[index]["order_time"] for item in signals)
        assert reads == {("decision_time", "order_time"): count,
                         ("decision_time", "order_time", "target_json"): count}
        assert opens["files"] == 4
    finally:
        reader.close()


@pytest.mark.parametrize("invalid", ["duplicate", "reverse", "pit", "hour", "naive"])
def test_portfolio_validates_future_tail_before_first_delivery(tmp_path, monkeypatch, invalid):
    rows = [target_row(date(2024, 1, day)) for day in (2, 3, 4)]
    if invalid == "duplicate":
        rows[-1] = rows[-2].copy()
    elif invalid == "reverse":
        rows[-1], rows[-2] = rows[-2], rows[-1]
    elif invalid == "pit":
        rows[-1]["decision_time"] = rows[-1]["order_time"]
    elif invalid == "hour":
        rows[-1]["order_time"] += timedelta(minutes=1)
    else:
        for row in rows:
            row["decision_time"] = row["decision_time"].replace(tzinfo=None)
    context = target_context(tmp_path, monkeypatch, (rows[:2], rows[2:]))
    reader = targets.PortfolioTargetReader(context)
    try:
        with pytest.raises(ValueError, match="重复或倒退|开盘前可见|必须带时区"):
            list(targets.portfolio_target_rows(context, instruments=(A, B), day=date(2024, 1, 2), reader=reader))
    finally:
        reader.close()


def test_portfolio_reader_skips_dates_without_releasing_future_targets(tmp_path, monkeypatch):
    rows = [target_row(date(2024, 1, day)) for day in (2, 4, 6)]
    context = target_context(tmp_path, monkeypatch, (rows,))
    reader = targets.PortfolioTargetReader(context)
    try:
        assert list(reader.rows_for_day(date(2024, 1, 1))) == []
        assert list(reader.rows_for_day(date(2024, 1, 3))) == []
        assert list(reader.rows_for_day(date(2024, 1, 4)))[0][0] == rows[1]
        assert list(reader.rows_for_day(date(2024, 1, 5))) == []
        assert list(reader.rows_for_day(date(2024, 1, 6)))[0][0] == rows[2]
        with pytest.raises(ValueError, match="日期必须递增"):
            list(reader.rows_for_day(date(2024, 1, 6)))
    finally:
        reader.close()


def test_portfolio_json_decision_must_match_production_row(tmp_path, monkeypatch):
    row = target_row(date(2024, 1, 2))
    row["decision_time"] += timedelta(hours=1)
    context = target_context(tmp_path, monkeypatch, ([row],))
    with pytest.raises(ValueError, match="决策时点与生产表不一致"):
        list(targets.portfolio_target_rows(context, instruments=(A,), day=date(2024, 1, 2)))


def test_portfolio_payload_batch_keeps_memory_limit(tmp_path, monkeypatch):
    context = target_context(tmp_path, monkeypatch, ([target_row(date(2024, 1, 2))],))
    context.effective_resource_budget.memory_bytes = 512
    with pytest.raises(ValueError, match="批超过内存预算"):
        list(targets.portfolio_target_rows(context, instruments=(A,), day=date(2024, 1, 2)))


def test_portfolio_reader_closes_open_payload_file_before_exhaustion(tmp_path, monkeypatch):
    context = target_context(tmp_path, monkeypatch, ([target_row(date(2024, 1, day)) for day in (2, 3, 4)],))
    original = pq.ParquetFile
    files = []

    def opened(path):
        file = original(path)
        files.append(file)
        return file

    monkeypatch.setattr(pq, "ParquetFile", opened)
    reader = targets.PortfolioTargetReader(context)
    assert len(list(reader.rows_for_day(date(2024, 1, 2)))) == 1
    assert len(files) == 2 and files[0].closed and not files[1].closed
    reader.close()
    assert files[1].closed


def test_futures_rule_points_use_only_indexed_candidates(monkeypatch):
    scope = futures_scope()
    payload = scope.rules.to_dict()
    base = next(row for row in payload["rules"] if row["instrument_id"] == AG
                and row["rule_id"].endswith(".margin.v1"))
    updated = {**base, "revision": 2, "available_at": "2024-01-03T10:00:00+08:00",
               "parameters": {**base["parameters"], "long_margin_ppm": 120000}}
    payload["rules"].append(updated)
    payload["rules"].sort(key=lambda row: (row["instrument_id"], row["rule_id"], row["revision"]))
    scope.rules = seal(payload, MinuteRuleSnapshotBundle)
    original = futures.MinuteRuleResolver
    counts = Counter()

    class CountedRules(tuple):
        def __iter__(self):
            counts["bundle_iterations"] += 1
            return super().__iter__()

    class CountedResolver(original):
        def candidates(self, **kwargs):
            counts["candidate_calls"] += 1
            return super().candidates(**kwargs)

    scope.rules = NS(sources=scope.rules.sources, rules=CountedRules(scope.rules.rules))
    monkeypatch.setattr(futures, "MinuteRuleResolver", CountedResolver)
    inputs = futures.FuturesInputs(scope, (AG, IF), DAYS)
    assert counts["bundle_iterations"] == 1
    assert counts["candidate_calls"] >= 4 * len(futures._RULE_KINDS)
    assert [(row["event_at"], row["parameters"]["long_margin_ppm"])
            for row in inputs._rules[DAYS[0]] if row["instrument_id"] == AG] == [
        ("2024-01-02T21:00:00+08:00", 90000), ("2024-01-03T10:00:00+08:00", 120000)]


def test_futures_daily_indexes_match_half_open_reference_without_full_iteration():
    inputs = futures.FuturesInputs(futures_scope(), (AG, IF), DAYS)
    events = [inputs.rule_settlement(*key) for key in inputs._settlements]
    expected = {}
    for index, day in enumerate(DAYS):
        start = min(futures._instant(item["start_at"], "start") for item in inputs.sessions
                    if item["trading_date"] == day)
        end = (min(futures._instant(item["start_at"], "start") for item in inputs.sessions
                   if item["trading_date"] == DAYS[index + 1]) if index + 1 < len(DAYS) else None)
        expected[day] = sorted((row for row in events if futures._instant(row["available_at"], "available") >= start
                                and (end is None or futures._instant(row["available_at"], "available") < end)),
                              key=lambda row: (row["available_at"], row["instrument_id"], row["trading_date"]))

    class NoIteration(dict):
        def items(self):
            pytest.fail("逐日交付不能扫描全窗口结算")

    class NoSessions(list):
        def __iter__(self):
            pytest.fail("逐日交付不能扫描全窗口会话")

    inputs._settlements = NoIteration(inputs._settlements)
    inputs.sessions = NoSessions(inputs.sessions)
    source = futures.FuturesSettlementSource(NS(), {}, {}, inputs)
    for day in DAYS:
        assert source.for_header(day) == expected[day]
        assert all(item["trading_date"] == day for item in inputs.sessions_by_day[day])
    assert expected[DAYS[0]] == []
    assert [row["instrument_id"] for row in expected[DAYS[1]]] == [AG, IF, AG, IF]


def test_futures_independent_settlement_reads_each_contract_day_once():
    inputs = futures.FuturesInputs(futures_scope(), (AG, IF), DAYS)
    source = futures.FuturesSettlementSource(NS(), {}, {}, inputs)
    calls = []

    def read(**kwargs):
        day = kwargs["filters"][0].value
        codes = kwargs["filters"][1].value
        calls.append((day, codes, kwargs["consumer_time"]))
        return iter((pa.RecordBatch.from_pylist([
            dict(date=day, code=code, price=108 + DAYS.index(day.isoformat())) for code in codes]),))

    source.dataset = NS(iter_batches_at=read)
    source.plan = NS(session_close_binding=NS(completion_time=lambda code, day: inputs._settlements[code, day]))
    source.columns = dict(date="date", code="code", settle_price="price")
    source.source_ref = "fixture:independent-settlement"
    assert source.for_header(DAYS[0]) == []
    events = source.for_header(DAYS[1])
    assert [row["price"] for row in events] == ["108", "108", "109", "109"]
    # AG 夜盘与 IF 日盘分别在各自下一会话可见，每个合约日恰读一次。
    assert len(calls) == 4
    delivered = [(code, day, at) for day, codes, at in calls for code in codes]
    assert sorted(delivered) == sorted((code, day, at) for (code, day), at in inputs._settlements.items())
    assert source._cache == {}


def test_futures_day_indexes_keep_contract_specific_session_dates():
    scope = futures_scope()
    payload = scope.calendar.to_dict()
    for policy in payload["policies"]:
        if policy["instrument"]["instrument_id"] == IF:
            policy["trading_dates"] = [DAYS[1], "2024-01-05"]
    scope.calendar = seal(payload, SessionPolicyBundle)
    inputs = futures.FuturesInputs(scope, (AG, IF), DAYS)
    assert [item["instrument_id"] for item in inputs.sessions_by_day[DAYS[0]]] == [AG]
    assert [item["instrument_id"] for item in inputs.sessions_by_day[DAYS[1]]] == [AG, IF]
    source = futures.FuturesSettlementSource(NS(), {}, {}, inputs)
    assert source.for_header(DAYS[0]) == []
    assert [(row["instrument_id"], row["trading_date"], row["available_at"])
            for row in source.for_header(DAYS[1])] == [
        (AG, DAYS[0], "2024-01-03T21:00:00+08:00"),
        (AG, DAYS[1], "2024-01-04T21:00:00+08:00"),
        (IF, DAYS[1], "2024-01-05T09:30:00+08:00")]


def test_native_target_index_reads_payload_once_for_multiple_symbols(tmp_path, monkeypatch):
    from research_pipeline.runtime.lean.native_data import direct_targets, _target_index

    rows = [target_row(date(2024, 1, day), weight=weight)
            for day, weight in ((2, 0.5), (3, 0), (4, 0.25))]
    context = target_context(tmp_path, monkeypatch, (rows[:2], rows[2:]))
    original = targets.PortfolioTargetReader._batches
    scans = Counter()

    def counted(self, columns):
        for batch in original(self, columns):
            scans[tuple(columns)] += batch.num_rows
            yield batch

    monkeypatch.setattr(targets.PortfolioTargetReader, "_batches", counted)
    descriptor, codes = direct_targets(context, {"instruments": [A.to_dict(), B.to_dict()]})
    index = _target_index(descriptor)
    start, middle, stop = (row["order_time"] for row in rows)
    request = dict(start_at=start - timedelta(seconds=1), end_at=stop, consumer_time=middle)
    assert codes == [A.instrument_id, B.instrument_id]
    assert [row["values"]["weight_ppb"] for row in index({**request, "symbol": A.instrument_id})] == [500000000, 0]
    assert [row["values"]["weight_ppb"] for row in index({**request, "symbol": B.instrument_id})] == [0, 0]
    assert scans == {("decision_time", "order_time", "target_json"): 3}


def test_native_event_order_uses_consumer_clock_and_stable_ties(tmp_path):
    from research_pipeline.runtime.lean.native_data import _sort_rows

    day = datetime(2024, 1, 2, 9, 30, tzinfo=ZONE)
    limit = day + timedelta(days=2)
    cut = day + timedelta(days=1)
    rows = [dict(symbol=code, time=day, end_time=day, available_at=available,
                 values={"revision": revision})
            for code, available, revision in (("B", cut, 2), ("A", day, 1),
                                                ("A", limit, 3), ("A", cut, 2))]
    request = dict(start_at=day - timedelta(seconds=1), end_at=limit, consumer_time=cut)
    visible = list(_sort_rows(rows, request, [pa.field("revision", pa.int64())],
                              128 * 1024**2, 0, tmp_path))
    assert [(row["symbol"], row["values"]["revision"]) for row in visible] == [("A", 1), ("A", 2), ("B", 2)]
