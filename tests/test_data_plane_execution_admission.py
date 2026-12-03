from __future__ import annotations

from datetime import date, datetime, timedelta
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import research_pipeline.catalog.discovery as discovery_module
from research_pipeline.catalog.discovery import (
    DuckDBObjectShape,
    DuckDBSourceInspector,
    JsonArrayProjectionEvidence,
    ObjectExecutionEvidence,
    classify_duckdb_object_shape,
)
from research_pipeline.catalog.errors import CatalogDriftError
from research_pipeline.data_plane import (
    DataPlaneExecutionBudget,
    DuckDBColumnarProvider,
    ProviderExecutionError,
)
from research_pipeline.data_plane.execution_estimate import (
    ExecutionEstimate,
    build_execution_estimate,
)
from research_pipeline.data_plane.providers.sql import (
    compile_json_array_projection_source,
)
from research_pipeline.platform import typed_canonical_hash

from test_data_plane_provider_contract import _plan


MARGIN_TARGET_VIEW = """
SELECT
    TRY_CAST(margin.margin_date AS DATE) AS date,
    CAST(kinds.type AS VARCHAR) AS type,
    CAST(json_extract_string(item.value, '$') AS VARCHAR) AS code
FROM _jqraw_margin_stocks AS margin,
     json_each(margin.margin_json) AS item,
     (VALUES ('cash'), ('sec')) AS kinds(type)
""".strip()


def _evidence(**changes: object) -> ObjectExecutionEvidence:
    values = {
        "object_name": _plan().object_name,
        "object_kind": "physical_table",
        "dependency_chain": (_plan().object_name,),
        "source_rows_upper": 1_000,
        "expanded_rows_upper": None,
        "variable_width_upper": (("fld_equity_daily_code", 12),),
        "has_json_expansion": False,
        "has_window": False,
        "has_order_by": False,
        "query_scope_hash": typed_canonical_hash(_plan().query.to_dict()),
        "database_revision": "a" * 64,
        "expansion_bound_method": None,
    }
    values.update(changes)
    return ObjectExecutionEvidence(**values)


def test_margin_target_shape_is_classified_without_executing_json_view() -> None:
    shape = classify_duckdb_object_shape(
        "margin_target",
        {
            "margin_target": ("view", MARGIN_TARGET_VIEW),
            "_jqraw_margin_stocks": ("table", None),
        },
    )

    assert shape == DuckDBObjectShape(
        object_kind="physical_table",
        dependency_order=("margin_target", "_jqraw_margin_stocks"),
        dependency_edges=(("margin_target", "_jqraw_margin_stocks"),),
        has_json_expansion=True,
        has_window=False,
        has_order_by=False,
    )


def test_view_dependency_graph_supports_wrappers_union_join_and_exists() -> None:
    objects = {
        "daily_price_unadjusted": (
            "view",
            "SELECT * FROM daily_price",
        ),
        "daily_price": (
            "view",
            'CREATE VIEW daily_price AS SELECT code FROM ((SELECT code FROM '
            '_jqraw_stock_daily) UNION ALL (SELECT code FROM '
            '_jq_stock_daily_api_fill)) AS "source"',
        ),
        "_jqraw_stock_daily": ("table", None),
        "_jq_stock_daily_api_fill": ("table", None),
        "index_price": (
            "view",
            "CREATE VIEW index_price AS (SELECT code FROM _jqraw_index_daily) "
            "UNION ALL (SELECT code FROM _jq_index_daily_api_fill)",
        ),
        "_jqraw_index_daily": ("table", None),
        "_jq_index_daily_api_fill": ("table", None),
        "is_st": (
            "view",
            "SELECT security.code, days.trade_date, "
            "EXISTS (SELECT 1 FROM _jqraw_st_periods periods "
            "WHERE periods.code=security.code) AS is_st "
            "FROM _jqraw_security security "
            "JOIN _jqraw_trade_days days ON TRUE",
        ),
        "_jqraw_security": ("table", None),
        "_jqraw_trade_days": ("table", None),
        "_jqraw_st_periods": ("table", None),
    }

    daily = classify_duckdb_object_shape("daily_price_unadjusted", objects)
    assert daily.dependency_order == (
        "daily_price_unadjusted",
        "daily_price",
        "_jqraw_stock_daily",
        "_jq_stock_daily_api_fill",
    )
    assert set(daily.dependency_edges) == {
        ("daily_price_unadjusted", "daily_price"),
        ("daily_price", "_jqraw_stock_daily"),
        ("daily_price", "_jq_stock_daily_api_fill"),
    }
    assert set(
        classify_duckdb_object_shape("index_price", objects).dependency_order
    ) == {
        "index_price",
        "_jqraw_index_daily",
        "_jq_index_daily_api_fill",
    }
    assert set(classify_duckdb_object_shape("is_st", objects).dependency_order) == {
        "is_st",
        "_jqraw_security",
        "_jqraw_trade_days",
        "_jqraw_st_periods",
    }
    is_st_shape = classify_duckdb_object_shape("is_st", objects)
    assert is_st_shape.has_join is True
    assert is_st_shape.has_exists is True
    assert daily.has_union_all is True


def test_duckdb_persisted_root_union_and_from_derived_queries_are_supported(
    tmp_path,
) -> None:
    database = tmp_path / "persisted-view-shapes.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE source_a(code INTEGER)")
        connection.execute("CREATE TABLE source_b(code INTEGER)")
        connection.execute(
            "CREATE VIEW root_union AS "
            "(SELECT code FROM source_a) UNION ALL (SELECT code FROM source_b)"
        )
        connection.execute(
            "CREATE VIEW derived_union AS SELECT * FROM "
            "((SELECT code FROM source_a) UNION ALL "
            "(SELECT code FROM source_b)) AS source"
        )
        rows = connection.execute(
            "SELECT view_name, sql FROM duckdb_views() "
            "WHERE view_name IN ('root_union', 'derived_union')"
        ).fetchall()
    objects = {
        "source_a": ("table", None),
        "source_b": ("table", None),
        **{str(name): ("view", str(sql)) for name, sql in rows},
    }

    for object_name in ("root_union", "derived_union"):
        shape = classify_duckdb_object_shape(object_name, objects)
        assert shape.has_union_all is True
        assert set(shape.dependency_order) == {
            object_name,
            "source_a",
            "source_b",
        }


def test_join_execution_evidence_does_not_materialize_cartesian_product(
    tmp_path,
) -> None:
    database = tmp_path / "bounded-join.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE TABLE _jqraw_security("
            "code VARCHAR, type VARCHAR, start_date DATE, end_date DATE)"
        )
        connection.execute(
            "INSERT INTO _jqraw_security "
            "SELECT 'noise-' || range::VARCHAR, 'fund', DATE '2022-01-01', "
            "DATE '2022-12-31' FROM range(100)"
        )
        connection.execute(
            "INSERT INTO _jqraw_security VALUES "
            "('000001.XSHE', 'stock', DATE '2022-01-01', DATE '2022-12-31')"
        )
        connection.execute("CREATE TABLE _jqraw_trade_days(trade_date DATE)")
        connection.execute(
            "INSERT INTO _jqraw_trade_days "
            "SELECT DATE '2022-01-01' + range::INTEGER FROM range(10)"
        )
        connection.execute(
            "CREATE TABLE _jqraw_st_periods("
            "code VARCHAR, start_date DATE, end_date DATE)"
        )
        connection.execute(
            "CREATE VIEW is_st AS SELECT security.code, days.trade_date AS date, "
            "EXISTS(SELECT 1 FROM _jqraw_st_periods AS periods "
            "WHERE periods.code = security.code "
            "AND periods.start_date <= days.trade_date "
            "AND days.trade_date < periods.end_date) AS is_st "
            "FROM _jqraw_security AS security "
            "JOIN _jqraw_trade_days AS days ON days.trade_date BETWEEN "
            "security.start_date AND security.end_date "
            "WHERE security.type = 'stock'"
        )
    inspector = DuckDBSourceInspector(
        database,
        source_profile="source",
        environment="test",
    )

    evidence = inspector.observe_execution_evidence(
        "is_st",
        projected_columns={"st_code": "code", "st_date": "date", "st_flag": "is_st"},
        variable_fields=("st_code",),
        query_scope_hash="f" * 64,
        statistics_sql=(
            "SELECT COUNT(*), MAX(octet_length(encode(code))) FROM is_st "
            "WHERE date BETWEEN ? AND ?"
        ),
        statistics_parameters=(date(2022, 1, 1), date(2022, 1, 10)),
        event_column="date",
        range_start=date(2022, 1, 1),
        range_end=date(2022, 1, 10),
    )

    # 101 个证券来源行 + 10 个交易日；不能误算成 101 * 10。
    assert evidence.source_rows_upper == 111


@pytest.mark.parametrize(
    "definition, message",
    [
        ("WITH x AS (SELECT * FROM source_a) SELECT * FROM x", "SQL 形状"),
        ("SELECT DISTINCT * FROM source_a", "SQL 形状"),
        ("SELECT code, COUNT(*) FROM source_a GROUP BY code", "SQL 形状"),
        ("SELECT * FROM other.source_a", "schema"),
        ("SELECT * FROM range(1000000), source_a", "relation function"),
        ("SELECT (SELECT MAX(code) FROM source_a) FROM source_a", "标量子查询"),
        (
            "SELECT code, (SELECT MAX(code) FROM source_a) AS latest FROM source_a",
            "标量子查询",
        ),
        ("SELECT ((SELECT MAX(code) FROM source_a)) FROM source_a", "标量子查询"),
        (
            "SELECT (SELECT * FROM (VALUES ('cash')) AS valueslist) FROM source_a",
            "标量子查询",
        ),
    ],
)
def test_view_classifier_rejects_shapes_without_bounded_contract(
    definition: str,
    message: str,
) -> None:
    with pytest.raises(CatalogDriftError, match=message):
        classify_duckdb_object_shape(
            "candidate",
            {
                "candidate": ("view", definition),
                "source_a": ("table", None),
            },
        )


def test_deduplicating_union_is_not_an_admitted_view_shape() -> None:
    with pytest.raises(CatalogDriftError, match="去重 UNION"):
        classify_duckdb_object_shape(
            "combined",
            {
                "combined": (
                    "view",
                    "SELECT * FROM source_a UNION SELECT * FROM source_b",
                ),
                "source_a": ("table", None),
                "source_b": ("table", None),
            },
        )


def test_unsupported_query_shape_is_rejected_before_provider_scan(
    tmp_path,
    monkeypatch,
) -> None:
    database = tmp_path / "unsupported-shape.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE source_a(code INTEGER)")
        connection.execute(
            "CREATE VIEW grouped AS SELECT code, COUNT(*) AS n "
            "FROM source_a GROUP BY code"
        )
    provider_opened = False

    def forbidden_provider_scan(*_args, **_kwargs):
        nonlocal provider_opened
        provider_opened = True
        raise AssertionError("不应打开 provider scan")

    monkeypatch.setattr(
        DuckDBColumnarProvider,
        "open_stream",
        forbidden_provider_scan,
    )
    inspector = DuckDBSourceInspector(
        database,
        source_profile="source",
        environment="test",
    )
    with pytest.raises(CatalogDriftError, match="SQL 形状"):
        inspector.observe_execution_evidence(
            "grouped",
            projected_columns={"code": "code", "n": "n"},
            variable_fields=(),
            query_scope_hash="f" * 64,
            statistics_sql="SELECT COUNT(*) FROM grouped",
        )
    assert provider_opened is False


class _TrackedConnection:
    def __init__(self, connection, statements: list[str]) -> None:
        self.connection = connection
        self.statements = statements

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.connection.close()

    def execute(self, sql, params=None):
        self.statements.append(str(sql))
        return self.connection.execute(sql, params or [])


def test_margin_target_scope_uses_raw_json_rows_and_finite_type_multiplier(
    tmp_path,
    monkeypatch,
) -> None:
    database = tmp_path / "margin.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE TABLE _jqraw_margin_stocks(margin_date VARCHAR, margin_json VARCHAR)"
        )
        connection.executemany(
            "INSERT INTO _jqraw_margin_stocks VALUES (?, ?)",
            [
                ("2022-01-01", '["A","B"]'),
                ("2022-01-02", '["C"]'),
                ("2022-01-03", "[]"),
                ("2022-01-04", None),
                ("2022-02-01", '["OUTSIDE"]'),
            ],
        )
        connection.execute(f"CREATE VIEW margin_target AS {MARGIN_TARGET_VIEW}")

    statements: list[str] = []
    monkeypatch.setattr(
        discovery_module,
        "_duckdb",
        lambda: SimpleNamespace(
            connect=lambda *args, **kwargs: _TrackedConnection(
                duckdb.connect(*args, **kwargs),
                statements,
            )
        ),
    )
    inspector = DuckDBSourceInspector(
        database,
        source_profile="source",
        environment="test",
    )
    common = {
        "object_name": "margin_target",
        "projected_columns": {
            "margin_date": "date",
            "margin_type": "type",
            "margin_code": "code",
        },
        "variable_fields": ("margin_type", "margin_code"),
        "event_column": "date",
        "range_start": date(2022, 1, 1),
        "range_end": date(2022, 1, 31),
    }
    cash = inspector.observe_execution_evidence(
        **common,
        query_scope_hash="a" * 64,
        scope_filters=(("type", "eq", ("cash",)),),
    )
    both = inspector.observe_execution_evidence(
        **common,
        query_scope_hash="b" * 64,
    )

    assert cash.source_rows_upper == 4
    assert cash.expanded_rows_upper == 3
    assert dict(cash.variable_width_upper) == {
        "margin_code": 1,
        "margin_type": 4,
    }
    assert both.expanded_rows_upper == 6
    march = dict(common, range_end=date(2022, 3, 1))
    across_batches = inspector.observe_execution_evidence(
        **march, query_scope_hash="e" * 64, scope_filters=(("type", "eq", ("cash",)),),
    )
    assert across_batches.source_rows_upper == 5
    assert across_batches.expanded_rows_upper == 4
    assert dict(across_batches.variable_width_upper)["margin_code"] == len("OUTSIDE")
    before_boundary = inspector.observe_execution_evidence(
        **dict(common, range_end=date(2022, 2, 1)), range_end_inclusive=False,
        query_scope_hash="c" * 64, scope_filters=(("type", "eq", ("cash",)),),
    )
    assert before_boundary.expanded_rows_upper == cash.expanded_rows_upper
    assert cash.expansion_bound_method == "database_scope_json_array_length_v1"
    assert cash.json_array_projection == JsonArrayProjectionEvidence(
        source_object="_jqraw_margin_stocks",
        source_event_column="margin_date",
        source_json_column="margin_json",
        event_output_column="date",
        discriminator_output_column="type",
        expanded_output_column="code",
        discriminator_values=("cash",),
    )
    assert cash.to_dict()["json_array_projection"] == (
        cash.json_array_projection.to_dict()
    )
    normalized = tuple(" ".join(statement.split()).lower() for statement in statements)
    assert any("from \"_jqraw_margin_stocks\"" in statement for statement in normalized)
    assert not any("from \"margin_target\"" in statement for statement in normalized)

    optimized_source = compile_json_array_projection_source(
        cash.json_array_projection
    )
    with duckdb.connect(str(database), read_only=True) as connection:
        optimized = connection.execute(
            f"SELECT date, type, code FROM {optimized_source} "
            "WHERE date BETWEEN ? AND ? AND type = ? "
            "ORDER BY date, type, code",
            [date(2022, 1, 1), date(2022, 1, 31), "cash"],
        ).fetchall()
        original = connection.execute(
            "SELECT date, type, code FROM margin_target "
            "WHERE date BETWEEN ? AND ? AND type = ? "
            "ORDER BY date, type, code",
            [date(2022, 1, 1), date(2022, 1, 31), "cash"],
        ).fetchall()
    assert optimized == original


@pytest.mark.parametrize("invalid_json", ["not-json", '{}', '"scalar"'])
def test_margin_target_rejects_invalid_or_non_array_json(
    tmp_path,
    invalid_json: str,
) -> None:
    database = tmp_path / "invalid-margin.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE TABLE _jqraw_margin_stocks(margin_date VARCHAR, margin_json VARCHAR)"
        )
        connection.execute(
            "INSERT INTO _jqraw_margin_stocks VALUES ('2022-01-01', ?)",
            [invalid_json],
        )
        connection.execute(f"CREATE VIEW margin_target AS {MARGIN_TARGET_VIEW}")
    inspector = DuckDBSourceInspector(
        database,
        source_profile="source",
        environment="test",
    )
    with pytest.raises(CatalogDriftError, match="非法 JSON 或非数组"):
        inspector.observe_execution_evidence(
            "margin_target",
            projected_columns={
                "margin_date": "date",
                "margin_type": "type",
                "margin_code": "code",
            },
            variable_fields=("margin_type", "margin_code"),
            query_scope_hash="d" * 64,
            event_column="date",
            range_start=date(2022, 1, 1),
            range_end=date(2022, 1, 31),
        )


def _write_minute_partition(root, month: int, row_count: int) -> None:
    partition = root / "stock" / "year=2022" / f"month={month:02d}"
    partition.mkdir(parents=True, exist_ok=True)
    start = datetime(2022, month, 1)
    table = pa.table(
        {
            "event_time": [start + timedelta(minutes=index) for index in range(row_count)],
            "code": ["000001.XSHE"] * row_count,
            "value": [float(index) for index in range(row_count)],
            "unused_payload": ["x" * 256] * row_count,
        }
    )
    pq.write_table(
        table,
        partition / "data.parquet",
        compression="gzip",
        row_group_size=row_count,
    )


def test_parquet_scope_uses_peak_query_month_and_footer_uncompressed_bytes(
    tmp_path,
) -> None:
    parquet_root = tmp_path / "minute"
    _write_minute_partition(parquet_root, 1, 800)
    _write_minute_partition(parquet_root, 2, 1_500)
    _write_minute_partition(parquet_root, 3, 100)
    parquet_glob = str(
        parquet_root / "stock" / "year=*" / "month=*" / "*.parquet"
    ).replace("\\", "/")
    database = tmp_path / "minute.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE VIEW minute_view AS "
            "SELECT event_time, code, value "
            f"FROM read_parquet('{parquet_glob}', hive_partitioning=true)"
        )

    inspector = DuckDBSourceInspector(
        database,
        source_profile="source",
        environment="test",
    )
    arguments = {
        "object_name": "minute_view",
        "projected_columns": {
            "minute_dt": "event_time",
            "minute_code": "code",
            "minute_value": "value",
        },
        "variable_fields": ("minute_code",),
        "query_scope_hash": "c" * 64,
        "event_column": "event_time",
        "range_start": datetime(2022, 1, 1, 6),
        "range_end": datetime(2022, 2, 2),
        "range_end_inclusive": False,
    }
    evidence = inspector.observe_execution_evidence(**arguments)

    february = pq.ParquetFile(
        parquet_root / "stock" / "year=2022" / "month=02" / "data.parquet"
    )
    row_group = february.metadata.row_group(0)
    expected_uncompressed = sum(
        row_group.column(index).total_uncompressed_size
        for index in (0, 1, 2)
    )
    assert evidence.source_rows_upper == 2_300
    assert evidence.partition_count == 2
    assert evidence.partition_rows_upper == 1_500
    assert evidence.partition_key == "2022-02"
    assert evidence.partition_uncompressed_bytes_upper == expected_uncompressed
    assert expected_uncompressed > (
        parquet_root / "stock" / "year=2022" / "month=02" / "data.parquet"
    ).stat().st_size

    _write_minute_partition(parquet_root, 4, 5_000)
    with_extra_outside_month = inspector.observe_execution_evidence(**arguments)
    assert (
        with_extra_outside_month.partition_count,
        with_extra_outside_month.partition_rows_upper,
        with_extra_outside_month.partition_uncompressed_bytes_upper,
        with_extra_outside_month.partition_key,
    ) == (
        evidence.partition_count,
        evidence.partition_rows_upper,
        evidence.partition_uncompressed_bytes_upper,
        evidence.partition_key,
    )


def test_parquet_scope_rejects_footer_time_outside_file_month(tmp_path) -> None:
    parquet_root = tmp_path / "minute" / "stock" / "year=2022" / "month=01"
    parquet_root.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "event_time": [datetime(2022, 2, 1, 9, 31)],
                "code": ["000001.XSHE"],
                "value": [1.0],
            }
        ),
        parquet_root / "data.parquet",
    )
    parquet_glob = str(
        tmp_path
        / "minute"
        / "stock"
        / "year=*"
        / "month=*"
        / "data.parquet"
    ).replace("\\", "/")
    database = tmp_path / "bad-minute.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE VIEW minute_view AS "
            "SELECT event_time, code, value "
            f"FROM read_parquet('{parquet_glob}', hive_partitioning=true)"
        )
    inspector = DuckDBSourceInspector(
        database,
        source_profile="source",
        environment="test",
    )
    with pytest.raises(CatalogDriftError, match="越出文件月份"):
        inspector.observe_execution_evidence(
            "minute_view",
            projected_columns={
                "minute_dt": "event_time",
                "minute_code": "code",
                "minute_value": "value",
            },
            variable_fields=("minute_code",),
            query_scope_hash="e" * 64,
            event_column="event_time",
            range_start=datetime(2022, 1, 1),
            range_end=datetime(2022, 2, 1),
            range_end_inclusive=False,
        )


def test_json_expansion_without_current_production_bound_is_rejected() -> None:
    plan = _plan()
    evidence = _evidence(
        object_name=plan.object_name,
        object_kind="physical_table",
        dependency_chain=(plan.object_name, "_jqraw_margin_stocks"),
        source_rows_upper=None,
        has_json_expansion=True,
        variable_width_upper=(),
    )

    with pytest.raises(ProviderExecutionError, match="JSON 展开.*上界"):
        build_execution_estimate(
            plan,
            evidence=evidence,
            execution_budget=DataPlaneExecutionBudget(
                memory_bytes=8 * 1024**3,
                temp_bytes=32 * 1024**3,
                cpu_slots=2,
            ),
        )


def test_execution_estimate_uses_memory_and_temp_not_output_max_bytes() -> None:
    plan = _plan(max_bytes=10_000_000_000, batch_size=128)
    evidence = _evidence(
        query_scope_hash=typed_canonical_hash(plan.query.to_dict()),
        source_rows_upper=1_000,
        expanded_rows_upper=8_000_000,
        has_json_expansion=True,
        expansion_bound_method="database_scope_stat_v1",
    )

    with pytest.raises(ProviderExecutionError, match="memory/temp"):
        build_execution_estimate(
            plan,
            evidence=evidence,
            execution_budget=DataPlaneExecutionBudget(
                memory_bytes=256 * 1024**2,
                temp_bytes=0,
                cpu_slots=1,
            ),
        )

    accepted = build_execution_estimate(
        plan,
        evidence=evidence,
        execution_budget=DataPlaneExecutionBudget(
            memory_bytes=256 * 1024**2,
            temp_bytes=100_000_000,
            cpu_slots=1,
        ),
    )
    assert accepted.output_max_bytes == plan.query.budget.max_bytes
    assert accepted.required_temp_bytes > 0
    assert accepted.execution_budget == {
        "memory_bytes": 256 * 1024**2,
        "temp_bytes": 100_000_000,
        "cpu_slots": 1,
    }


def test_execution_estimate_rejects_stale_scope_evidence() -> None:
    plan = _plan()
    with pytest.raises(ProviderExecutionError, match="查询范围"):
        build_execution_estimate(
            plan,
            evidence=_evidence(query_scope_hash="b" * 64),
            execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        )


def test_execution_estimate_v4_round_trip_rejects_old_contract() -> None:
    projection = JsonArrayProjectionEvidence(
        source_object=_plan().object_name,
        source_event_column="date",
        source_json_column="payload",
        event_output_column="date",
        discriminator_output_column="code",
        expanded_output_column="close",
        discriminator_values=("cash",),
    )
    estimate = build_execution_estimate(
        _plan(),
        evidence=_evidence(
            expanded_rows_upper=1_000,
            has_json_expansion=True,
            expansion_bound_method="database_scope_json_array_length_v1",
            json_array_projection=projection,
        ),
        execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
    )
    payload = estimate.to_dict()

    assert ExecutionEstimate.from_dict(payload) == estimate
    legacy = {**payload, "contract_version": "data-plane-execution-estimate-v3"}
    with pytest.raises(ProviderExecutionError, match="版本不受支持"):
        ExecutionEstimate.from_dict(legacy)
