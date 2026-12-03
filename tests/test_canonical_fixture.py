from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from canonical_fixtures import create_canonical_cn_stock_duckdb


def test_canonical_fixture_has_required_tables_and_columns(tmp_path):
    db_path = create_canonical_cn_stock_duckdb(tmp_path)

    with duckdb.connect(str(db_path), read_only=True) as conn:
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        assert {"trading_calendar", "daily_price", "finance_stock_valuation"} <= tables

        daily_columns = _columns(conn, "daily_price")
        valuation_columns = _columns(conn, "finance_stock_valuation")
        calendar_columns = _columns(conn, "trading_calendar")

        assert {"date", "code", "open", "close", "paused"} <= daily_columns
        assert {"day", "code", "market_cap", "pb_ratio"} <= valuation_columns
        assert {"date", "market", "is_open"} <= calendar_columns
        assert conn.execute("SELECT count(*) FROM trading_calendar WHERE is_open").fetchone()[0] >= 4
        assert conn.execute("SELECT count(DISTINCT code) FROM daily_price").fetchone()[0] == 3


def test_canonical_fixture_supports_market_capital_alias(tmp_path):
    db_path = create_canonical_cn_stock_duckdb(tmp_path, use_market_cap_alias=True)

    with duckdb.connect(str(db_path), read_only=True) as conn:
        valuation_columns = _columns(conn, "finance_stock_valuation")
        assert "market_capital" in valuation_columns
        assert "market_cap" not in valuation_columns


def test_canonical_fixture_refuses_non_tmp_path_workspace():
    repo_root = Path(__file__).parents[2]

    with pytest.raises(ValueError, match="canonical fixture 只能写入 tmp_path"):
        create_canonical_cn_stock_duckdb(repo_root)


def _columns(conn: duckdb.DuckDBPyConnection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info('{table}')").fetchall()}
