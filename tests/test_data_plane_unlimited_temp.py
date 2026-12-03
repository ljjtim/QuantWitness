"""不限临时空间沿数据执行链传递，有限准入证明保持原样。"""
from dataclasses import replace
from datetime import date

import duckdb
import pytest

from research_pipeline.data_plane import DataPlaneExecutionBudget, DuckDBColumnarProvider
from research_pipeline.data_plane.execution_budget import build_provider_execution_plan
from test_data_plane_provider_contract import _plan, _execution_budget, _execution_estimate, _rows


def test_unlimited_runtime_budget_accepts_finite_admission():
    plan = _plan()
    finite = replace(_execution_budget(), temp_bytes=1024)
    estimate = _execution_estimate(plan, finite)
    unlimited = replace(finite, temp_bytes=None)
    assert estimate.accepts_runtime_budget(unlimited)
    assert not estimate.accepts_runtime_budget(replace(finite, temp_bytes=0))
    allocation = build_provider_execution_plan(plan, unlimited)
    assert allocation.temp_bytes is None
    assert allocation.approved_process_memory_bytes == finite.memory_bytes
    assert estimate.execution_temp_bytes == 1024


@pytest.mark.parametrize('temp_bytes', [None, 0, 1024 * 1024])
def test_duckdb_provider_applies_temp_choice(tmp_path, monkeypatch, temp_bytes):
    source = tmp_path / 'source.duckdb'
    with duckdb.connect(str(source)) as connection:
        connection.execute('CREATE TABLE daily_price_unadjusted(date DATE, code VARCHAR, close DOUBLE)')
        rows = _rows()
        for idx in range(len(rows['date'])):
            connection.execute(
                'INSERT INTO daily_price_unadjusted VALUES (?, ?, ?)',
                [rows['date'][idx], rows['code'][idx], rows['close'][idx]],
            )
    calls = []
    connect = duckdb.connect

    class Connection:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, sql, *args):
            calls.append((sql, args))
            return self.connection.execute(sql, *args)

        def __getattr__(self, name):
            return getattr(self.connection, name)

    def tracked(*args, **kwargs):
        connection = connect(*args, **kwargs)
        return Connection(connection)

    monkeypatch.setattr(duckdb, 'connect', tracked)
    plan = _plan()
    budget = replace(_execution_budget(), temp_bytes=temp_bytes)
    with DuckDBColumnarProvider(source).open_stream(
        plan, execution_budget=budget, execution_estimate=_execution_estimate(plan),
        scratch_root=tmp_path / 'scratch',
    ) as stream:
        table = stream.read_table()
    assert table.num_rows == 3
    settings = [args[0][0] for sql, args in calls if sql == 'SET max_temp_directory_size = ?']
    assert settings == ([] if temp_bytes == 0 else ['-1' if temp_bytes is None else f'{temp_bytes}B'])
    assert not list((tmp_path / 'scratch').glob('duckdb-temp-*'))
