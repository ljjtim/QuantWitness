"""同次准入复用只读连接，仍逐请求检查结构和查询范围。"""
from synthetic_catalog_fixture import load_synthetic_compiled_catalog
from types import SimpleNamespace

import duckdb
import pytest

from research_pipeline.catalog import CatalogPreflight, compile_catalog
from research_pipeline.catalog.discovery import DuckDBSourceInspector
from research_pipeline.catalog.errors import CatalogDriftError
import research_pipeline.catalog.discovery as discovery
from test_catalog_compiler import _fixture


def _source(tmp_path, monkeypatch):
    path = tmp_path / "source.duckdb"
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE TABLE prices(code VARCHAR)")
        connection.execute("INSERT INTO prices VALUES ('A'), ('BB'), ('BB')")
    opened = []
    connect = duckdb.connect

    def counted(path, *, read_only):
        assert read_only is True
        connection = connect(path, read_only=read_only)
        opened.append(connection)
        return connection

    monkeypatch.setattr(discovery, "_duckdb", lambda: SimpleNamespace(connect=counted))
    return path, opened


def _evidence(inspector, code):
    return inspector.observe_execution_evidence(
        "prices", projected_columns={"code": "code"}, variable_fields=("code",),
        query_scope_hash="a" * 64,
        statistics_sql="SELECT count(*), max(length(code)) FROM prices WHERE code = ?",
        statistics_parameters=(code,),
    )


def test_session_reuses_one_readonly_connection_and_keeps_each_query_scope(tmp_path, monkeypatch):
    path, opened = _source(tmp_path, monkeypatch)
    inspector = DuckDBSourceInspector(path, source_profile="source", environment="test")
    expected_schema = inspector.observe_current_schema("prices")
    expected = _evidence(inspector, "BB")
    assert len(opened) == 2
    with inspector:
        assert inspector.observe_current_schema("prices") == expected_schema
        first = _evidence(inspector, "A")
        second = _evidence(inspector, "BB")
        assert first.source_rows_upper == 1
        assert first.variable_width_upper == (("code", 1),)
        assert second == expected
        assert second.source_rows_upper == 2
        assert len(opened) == 3
    with pytest.raises(duckdb.ConnectionException, match="closed"):
        opened[-1].execute("SELECT 1")
    assert _evidence(inspector, "BB") == expected
    assert len(opened) == 4


@pytest.mark.parametrize("failure", ["missing_schema", "invalid_statistics"])
def test_session_closes_on_rejection_and_can_be_reopened(tmp_path, monkeypatch, failure):
    path, opened = _source(tmp_path, monkeypatch)
    inspector = DuckDBSourceInspector(path, source_profile="source", environment="test")
    error = CatalogDriftError if failure == "missing_schema" else duckdb.Error
    with pytest.raises(error):
        with inspector:
            if failure == "missing_schema":
                inspector.observe_current_schema("missing")
            else:
                inspector.observe_execution_evidence(
                    "prices", projected_columns={"code": "code"}, variable_fields=(),
                    query_scope_hash="a" * 64, statistics_sql="SELECT missing FROM prices",
                )
    assert len(opened) == 1
    with pytest.raises(duckdb.ConnectionException, match="closed"):
        opened[0].execute("SELECT 1")
    with inspector:
        assert _evidence(inspector, "BB").source_rows_upper == 2
    assert len(opened) == 2


def test_session_still_rejects_catalog_schema_drift(tmp_path):
    path, inspector, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    catalog = compile_catalog(
        baseline=baseline, expected_baseline_hash=baseline.content_hash,
        manifest=manifest, contracts=contracts, decisions=decisions,
        release_root=tmp_path / "releases",
    )
    preflight = CatalogPreflight(catalog)
    arguments = dict(inspector=inspector, dataset_id="prices", dataset_version=1,
                     source_profile="source", environment="test", binding_version=1)
    with inspector:
        assert preflight.resolve_current_binding(**arguments)[1].passed
    with duckdb.connect(str(path)) as connection:
        connection.execute("ALTER TABLE prices ADD COLUMN volume BIGINT")
    with inspector, pytest.raises(CatalogDriftError, match="schema"):
        preflight.resolve_current_binding(**arguments)

@pytest.mark.parametrize("fail_second_budget", [False, True])
def test_package_admit_owns_one_session_for_multiple_requests(tmp_path, monkeypatch, fail_second_budget):
    from research_pipeline.application import research_plan
    from research_pipeline.catalog import CompiledCatalog
    from research_pipeline.data_plane import DataPlaneExecutionBudget, ProviderExecutionError
    from test_data_plane_provider_contract import _plan
    path = tmp_path / "admit.duckdb"
    with duckdb.connect(str(path)) as connection:
        connection.execute("""CREATE TABLE daily_price_unadjusted(
            code VARCHAR, date DATE, open DOUBLE, close DOUBLE, low DOUBLE,
            high DOUBLE, volume DOUBLE, money DOUBLE, factor DOUBLE,
            high_limit DOUBLE, low_limit DOUBLE, avg DOUBLE, pre_close DOUBLE, paused TINYINT)""")
        connection.execute("""INSERT INTO daily_price_unadjusted(code,date,close)
            VALUES ('000001.XSHE','2025-01-02',10), ('600000.XSHG','2025-01-02',11),
                   ('600000.XSHG','2025-01-03',12)""")
    opened = []
    connect = duckdb.connect
    def counted(path, *, read_only):
        assert read_only is True
        connection = connect(path, read_only=True)
        opened.append(connection)
        return connection
    monkeypatch.setattr(discovery, "_duckdb", lambda: SimpleNamespace(connect=counted))
    budget = DataPlaneExecutionBudget(256 * 1024**2, 0, 1)
    queries = SimpleNamespace(request_ids=("a", "b"), queries=(
        _plan(instruments=("000001.XSHE",)).query,
        _plan(instruments=("600000.XSHG",)).query))
    def admit():
        return research_plan._auto_admit_queries(None, catalog=load_synthetic_compiled_catalog(),
            data_db=path, source_db=(), execution_budgets={"a": budget,
                "b": DataPlaneExecutionBudget(255 * 1024**2, 0, 1) if fail_second_budget else budget},
            query_result=queries)
    if fail_second_budget:
        with pytest.raises(ProviderExecutionError, match="256 MiB"):
            admit()
    else:
        plans, estimates, _, unchanged = admit()
        assert set(plans) == set(estimates) == {"a", "b"}
        assert unchanged
    assert len(opened) == 1
    with pytest.raises(duckdb.ConnectionException, match="closed"):
        opened[0].execute("SELECT 1")
