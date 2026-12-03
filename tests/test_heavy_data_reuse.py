"""单请求只读数据库实例复用的生命周期和取数合同。"""
from __future__ import annotations

from dataclasses import replace
from datetime import date

import duckdb
import pyarrow as pa
import pytest

from research_pipeline.catalog import DuckDBSourceInspector
from research_pipeline.data_plane import ArtifactResolver, DatasetArtifactRef
from research_pipeline.data_plane import service
from research_pipeline.data_plane.errors import QualityGateError, SnapshotIntegrityError, SourceChangedError
from test_data_plane_provider_contract import _execution_budget, _execution_estimate, _plan
from test_temporal_query_selection_regressions import _row, _synthetic_plan


def _source(tmp_path, *, temporal=False, duplicate=False):
    plan = _synthetic_plan("revision") if temporal else _plan()
    if temporal:
        rows = [_row(end=31, available=day, revision=day, value=value)
                for day, value in [(3, 10.0), (5, 20.0), (25, 30.0)]]
    else:
        rows = [{"date": date(2025, 1, 3), "code": "000001.XSHE", "close": 11.0},
                {"date": date(2025, 1, 2), "code": "000001.XSHE", "close": 10.0}]
        if duplicate:
            rows.append(dict(rows[-1]))
    database = tmp_path / "source.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.register("input_rows", pa.Table.from_pylist(rows))
        connection.execute(f'CREATE TABLE "{plan.object_name}" AS SELECT * FROM input_rows')
    inventory = DuckDBSourceInspector(
        database, source_profile=plan.source_profile, environment=plan.environment,
    ).observe_current_schema(plan.object_name)
    return database, replace(plan, expected_schema_revision=inventory.schema_revision)


def _materialize(tmp_path, database, plan, name="artifacts"):
    root = tmp_path / name
    result = service.materialize_dataset_plan(
        plan=plan, data_db=database, artifact_root=root,
        execution_budget=_execution_budget(), execution_estimate=_execution_estimate(plan),
        scratch_root=tmp_path / (name + "-scratch"),
    )
    dataset = ArtifactResolver(root).resolve(DatasetArtifactRef.from_dict(result["reference"]))
    return result, dataset


def test_source_stays_open_through_independent_observations(tmp_path, monkeypatch):
    database, plan = _source(tmp_path)
    real_connect = duckdb.connect
    active = set()
    observed = []

    class Connection:
        def __init__(self, raw):
            self.raw = raw
            active.add(self)

        def __getattr__(self, name):
            return getattr(self.raw, name)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.close()

        def close(self):
            self.raw.close()
            active.discard(self)

    def connect(*args, **kwargs):
        assert kwargs.get("read_only") is True
        return Connection(real_connect(*args, **kwargs))

    original_probe = service.probe_duckdb_source

    def probe(*args, **kwargs):
        revision = original_probe(*args, **kwargs)
        observed.append(len(active))
        return revision

    monkeypatch.setattr(duckdb, "connect", connect)
    monkeypatch.setattr(service, "probe_duckdb_source", probe)
    result, dataset = _materialize(tmp_path, database, plan)
    assert observed == [1, 1]
    assert not active
    assert result["database_unchanged"] is True
    batches = list(dataset.iter_batches(columns=plan.query.field_ids, batch_size=1))
    assert pa.Table.from_batches(batches).to_pylist() == [
        {"fld_equity_daily_date": date(2025, 1, 2), "fld_equity_daily_code": "000001.XSHE", "fld_equity_daily_close": 10.0},
        {"fld_equity_daily_date": date(2025, 1, 3), "fld_equity_daily_code": "000001.XSHE", "fld_equity_daily_close": 11.0},
    ]


def test_new_request_reads_current_source_without_cross_run_cache(tmp_path):
    database, plan = _source(tmp_path)
    first, _ = _materialize(tmp_path, database, plan, "first")
    with duckdb.connect(str(database)) as connection:
        connection.execute(f'UPDATE "{plan.object_name}" SET close=? WHERE date=?', [12.0, date(2025, 1, 3)])
    second, dataset = _materialize(tmp_path, database, plan, "second")
    batches = list(dataset.iter_batches(columns=plan.query.field_ids))
    assert pa.Table.from_batches(batches).column("fld_equity_daily_close").to_pylist() == [10.0, 12.0]
    assert first["reference"]["source_revision_hash"] != second["reference"]["source_revision_hash"]


def test_full_temporal_version_stream_and_consumer_selection_are_preserved(tmp_path):
    database, plan = _source(tmp_path, temporal=True)
    _, dataset = _materialize(tmp_path, database, plan)
    assert dataset.manifest["temporal_source"] is True
    assert dataset.manifest["row_count"] == 3
    for day, revision in [(4, 3), (6, 5), (26, 25)]:
        batches = list(dataset.iter_batches_at(
            plan=plan, consumer_time=date(2025, 1, day), columns=plan.query.field_ids,
        ))
        rows = pa.Table.from_batches(batches).to_pylist()
        assert rows == [{"entity": 1, "start": date(2025, 1, 2), "revision": date(2025, 1, revision)}]


@pytest.mark.parametrize("failure", ["schema", "duplicate", "source_revision"])
def test_failure_rejects_publication_and_releases_source(tmp_path, monkeypatch, failure):
    database, plan = _source(tmp_path, duplicate=failure == "duplicate")
    error = QualityGateError
    if failure == "schema":
        plan = replace(plan, expected_schema_revision="different-schema")
        error = SnapshotIntegrityError
    elif failure == "source_revision":
        original_probe = service.probe_duckdb_source
        probes = []

        def probe(*args, **kwargs):
            revision = original_probe(*args, **kwargs)
            probes.append(revision)
            if len(probes) == 2:
                changed = replace(revision.files[0], mtime_ns=revision.files[0].mtime_ns + 1)
                return replace(revision, files=(changed,))
            return revision

        monkeypatch.setattr(service, "probe_duckdb_source", probe)
        error = SourceChangedError
    with pytest.raises(error):
        _materialize(tmp_path, database, plan)
    assert not list((tmp_path / "artifacts").rglob("COMMITTED"))
    assert not list((tmp_path / "artifacts").rglob(".staging-*"))
    with duckdb.connect(str(database)) as connection:
        connection.execute(f'UPDATE "{plan.object_name}" SET close=13.0')
