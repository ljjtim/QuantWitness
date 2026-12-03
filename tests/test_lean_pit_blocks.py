"""直读日期块只向当前 LEAN 时钟交付可见事实。"""

from datetime import date, datetime
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pytest

from research_pipeline import lean_data
from research_pipeline.data_plane.admission import AdmittedQueryPlan
from research_pipeline.data_plane.query_ir import (
    DateRangeV1, QueryBudget, QueryIR, QueryPurpose, SortKey, UniverseSelection,
)
from research_pipeline.data_plane.temporal import SelectionClock, TemporalSelectionPlan, VisibilityFilter


def _reader(monkeypatch, *, clock, rule, budget=32):
    fields = (("published", "date32"), ("code", "string"), ("sequence", "int64"))
    names = tuple(field for field, _type in fields)
    earliest, latest = date(2026, 11, 5), date(2026, 11, 13)
    query = QueryIR(
        "fixture.publications", 1, names, QueryPurpose.FEATURE, DateRangeV1(earliest, latest),
        UniverseSelection(("000001.XSHE",)), (), tuple(SortKey(field) for field in ("code", "sequence", "published")),
        QueryBudget(budget, 100_000, 1), as_of=latest.isoformat(),
    )
    selection = TemporalSelectionPlan(
        SelectionClock("consumer_decision_time"), "published", names, names, fields,
        source_timezone="Asia/Shanghai", visibility_filter=VisibilityFilter("published", clock),
    )
    plan = AdmittedQueryPlan(
        query, "catalog", "binding", 1, "attestation", "data", "test", "schema", "available",
        "revision", "publications", tuple((name, name) for name in names), fields,
        tuple((name, False) for name in names), names, "published", "code", selection, "research_observation",
    )
    connection = duckdb.connect()
    connection.register("publications", pa.table({
        "published": [earliest, date(2026, 11, 7), date(2026, 11, 9), latest, earliest],
        "code": ["000001.XSHE"] * 4 + ["600001.XSHG"],
        "sequence": [3, 2, 1, 0, 9],
    }))
    monkeypatch.setattr(duckdb, "connect", lambda *_args, **_kwargs: connection)
    monkeypatch.setattr(lean_data, "register_pit_shutdown", lambda: None)
    algorithm = SimpleNamespace(utc_time=datetime.fromisoformat("2026-11-09T01:29:59+00:00"))
    reader = lean_data.ReadOnlyPIT(algorithm, {
        "facts": dict(database="fixture", plan=plan.to_dict(), columns=("sequence",),
                      daily_time=dict(rule=rule, sessions=[
                          "2026-11-05", "2026-11-06", "2026-11-09", "2026-11-10", "2026-11-13", "2026-11-16",
                      ]),
                      memory_bytes=64 * 1024 * 1024, threads=1),
    })
    return reader, algorithm


@pytest.mark.parametrize(("clock", "rule"), [
    (True, "next_session_open_following_publication_date"),
    (False, "business_effective_date"),
])
def test_block_keeps_revisions_order_and_current_clock(monkeypatch, clock, rule):
    reader, algorithm = _reader(monkeypatch, clock=clock, rule=rule)
    try:
        first = reader.read("facts")
        assert first.column_names == ["sequence"]
        assert first["sequence"].to_pylist() == ([3] if clock else [2, 3])
        algorithm.utc_time = datetime.fromisoformat("2026-11-09T01:30:00+00:00")
        assert reader.read("facts")["sequence"].to_pylist() == [2, 3]
        algorithm.utc_time = datetime.fromisoformat("2026-11-10T01:30:00+00:00")
        assert reader.read("facts")["sequence"].to_pylist() == [1, 2, 3]
        assert reader.read("facts", start=date(2026, 11, 7),
                           end=date(2026, 11, 8))["sequence"].to_pylist() == [2]
        assert reader.statistics["facts"]["queries"] == 1
        assert reader.statistics["facts"]["block_hits"] == 3
    finally:
        reader.close()


def test_oversized_block_falls_back_to_budgeted_visible_query(monkeypatch):
    reader, algorithm = _reader(
        monkeypatch, clock=True, rule="next_session_open_following_publication_date", budget=1,
    )
    try:
        assert reader.read("facts")["sequence"].to_pylist() == [3]
        assert reader.statistics["facts"]["queries"] == 2
        algorithm.utc_time = datetime.fromisoformat("2026-11-09T01:30:00+00:00")
        with pytest.raises(ValueError, match="超出已准入"):
            reader.read("facts")
    finally:
        reader.close()


def test_pit_block_days_scales_with_block_memory_budget():
    assert lean_data._pit_block_days(64 * 1024**2) == 28
    assert lean_data._pit_block_days(256 * 1024**2) == 60
    assert lean_data._pit_block_days(1024**3) == 120
