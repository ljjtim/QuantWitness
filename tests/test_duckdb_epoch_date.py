from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import duckdb
import pytest

from research_pipeline.data_plane.providers.epoch_date import DuckDBEpochDateSource, _parse_select
from research_pipeline.data_plane.dataset_files import DatasetFilter
from research_pipeline.data_plane.direct_sources import _physical_date_scope
from research_pipeline.data_plane.query_ir import DateRangeV1


_DAY = date(2021, 11, 7)
_CORE_VIEW = """
    SELECT CAST(to_timestamp(epoch_value) AS DATE) AS event_day,
           code, COALESCE(factor, 1.0000000000) AS factor
    FROM (SELECT epoch_value, code, factor FROM raw_input
          UNION ALL
          SELECT epoch_value, code, factor FROM fill_input) AS source
"""
_OUTER_VIEW = "SELECT v.event_day AS day, v.code, v.factor FROM core_view AS v"


def _plan(name):
    return SimpleNamespace(
        object_name=name,
        event_time_field="event",
        field_types=(("event", "date32"),),
        column_map={"event": "day"},
        query=SimpleNamespace(time_range=DateRangeV1(_DAY, _DAY)),
    )


@pytest.mark.parametrize("zone", ["America/New_York", "Pacific/Kiritimati"])
def test_epoch_filter_preserves_calendar_day_and_both_union_branches(monkeypatch, zone):
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = ?", [zone])
        source = DuckDBEpochDateSource(connection)
        views = {"daily": _OUTER_VIEW, "core_view": _CORE_VIEW}
        read_calls = []

        def read_view(name):
            read_calls.append(name)
            return _parse_select(connection, views[name])

        monkeypatch.setattr(source, "_read_view", read_view)
        # 间隔跨过午夜、纽约夏令时回拨及同一秒的微秒舍入边界。
        inputs = """
            WITH raw_input(epoch_value, code, factor) AS (
                SELECT epoch(CAST(? AS TIMESTAMPTZ)) + offset_seconds, code, factor
                FROM (VALUES (-0.000001, 'prev', 3.0000000000),
                             (-0.0000001, 'round', 0.3210000001),
                             (0, 'open', NULL),
                             (86400, 'next24', 1.0000000001),
                             (90000, 'next25', 2.0000000001)) v(offset_seconds, code, factor)
            ), fill_input AS (
                SELECT epoch_value, 'fill' AS code, 0.1234567890 AS factor
                FROM raw_input WHERE code = 'open'
            )
        """
        suffix = " WHERE day BETWEEN ? AND ? ORDER BY day, code"
        expected = connection.execute(
            inputs + ", core_view AS (" + _CORE_VIEW + ") SELECT * FROM (" + _OUTER_VIEW + ")" + suffix,
            [_DAY, _DAY, _DAY],
        ).fetchall()
        expression, params = source.expression(_plan("daily"))
        assert expression is not None
        # 范围参数须出现在正式 SQL 的最前面。
        actual = connection.execute(
            "SELECT * FROM (" + inputs.replace("?", "DATE '2021-11-07'")
            + " SELECT * FROM " + expression + ") scoped" + suffix,
            [*params, _DAY, _DAY],
        ).fetchall()
        assert actual == expected
        assert "open" in {row[1] for row in actual}
        assert "fill" in {row[1] for row in actual}
        assert source.expression(_plan("daily")) == (expression, params)
        assert read_calls == ["daily", "core_view"]


def test_epoch_filter_skips_view_with_limit(monkeypatch):
    with duckdb.connect() as connection:
        source = DuckDBEpochDateSource(connection)
        monkeypatch.setattr(source, "_read_view", lambda name: _parse_select(
            connection,
            "SELECT CAST(to_timestamp(epoch_value) AS DATE) AS day FROM events LIMIT 1",
        ))
        assert source.expression(_plan("limited")) == (None, ())


def test_projected_date_filters_do_not_cross_a_limit():
    from test_data_plane_provider_contract import _plan as provider_plan

    plan = provider_plan()
    scope = plan.query.time_range
    filters = (DatasetFilter(plan.event_time_field, "eq", scope.end),)
    assert _physical_date_scope(plan, filters) == DateRangeV1(scope.end, scope.end)
    limited = replace(plan, query=replace(plan.query, limit=1))
    assert _physical_date_scope(limited, filters) == scope
