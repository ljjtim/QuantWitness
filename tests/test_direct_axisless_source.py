"""无证券轴的直接来源保留日期、主键和质量约束。"""
from contextlib import contextmanager
from dataclasses import replace
from datetime import date

import pyarrow as pa
import pytest

from research_pipeline.data_plane import UniverseSelection
from research_pipeline.data_plane import direct_sources as direct
from research_pipeline.data_plane.errors import QualityGateError
from test_data_plane_provider_contract import _plan, _execution_estimate


@pytest.mark.parametrize("source_kind", ["duckdb", "archived_parquet"])
@pytest.mark.parametrize("invalid", [None, "duplicate", "future"])
def test_axisless_scan_preserves_projection_and_quality(monkeypatch, source_kind, invalid):
    plan = _plan()
    event = plan.event_time_field
    value = "fld_equity_daily_close"
    fields = (event, value)
    plan = replace(
        plan,
        instrument_field=None,
        primary_key=(event,),
        query=replace(plan.query, field_ids=fields,
                      universe=UniverseSelection(snapshot_id="calendar"), filters=()),
        temporal_selection=replace(
            plan.temporal_selection, required_scan_fields=fields,
            public_projection=fields,
            field_types=tuple((field, dict(plan.field_types)[field]) for field in fields),
        ),
    )
    dates = [date(2025, 1, 2), date(2025, 1, 3)]
    if invalid == "duplicate":
        dates[1] = dates[0]
    elif invalid == "future":
        dates[1] = date(2025, 1, 11)
    table = pa.table({event: dates, value: [10.0, 11.0]})
    dataset = object.__new__(direct.DirectVerifiedDataset)
    dataset.plan = plan
    dataset.manifest = {"temporal_source": False, "source_kind": source_kind}
    dataset.schema = table.schema
    dataset.allowed_columns = fields
    dataset.max_batch_rows = 2
    dataset.max_batch_bytes = 1024
    dataset.estimate = _execution_estimate(plan)
    projections = []

    @contextmanager
    def source(*, columns, filters):
        projections.append(columns)
        projected = table.select(columns)
        yield ((plan, None, (), projected.schema, projected)
               if source_kind == "archived_parquet" else projected.to_batches())

    def archive_batches(data, files, original, schema, estimate, *, columns, filters):
        assert columns == (value, event)
        yield from data.to_batches()

    monkeypatch.setattr(dataset, "_source", source)
    monkeypatch.setattr("research_pipeline.data_plane.archive_read._archive_publish_batches", archive_batches)
    def scan():
        return list(dataset.iter_batches(columns=(value,), batch_size=1))
    if invalid:
        with pytest.raises(QualityGateError, match="重复" if invalid == "duplicate" else "PIT"):
            scan()
    else:
        batches = scan()
        assert pa.Table.from_batches(batches).to_pydict() == {value: [10.0, 11.0]}
        assert all(batch.num_rows == 1 for batch in batches)
    assert projections == [(value, event)]
