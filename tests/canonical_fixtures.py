from __future__ import annotations

from pathlib import Path
import tempfile

import duckdb


def create_canonical_cn_stock_duckdb(
    tmp_path: Path,
    *,
    use_market_cap_alias: bool = False,
    include_missing_signal_day: bool = False,
    omit_valuation: bool = False,
    short_calendar: bool = False,
) -> Path:
    """
    创建第十八阶段 canonical A 股小样本 DuckDB。

    这个 helper 只供测试使用，只允许写入 pytest/tmp 临时目录，避免误写仓库或真实数据目录。
    """
    base = _validate_tmp_path(tmp_path)
    db_path = base / "canonical_cn_stock.duckdb"
    if db_path.exists():
        db_path.unlink()

    valuation_column = "market_capital" if use_market_cap_alias else "market_cap"
    with duckdb.connect(str(db_path)) as conn:
        _create_daily_price(conn)
        _create_trading_calendar(conn, short_calendar=short_calendar)
        if not omit_valuation:
            _create_valuation(
                conn,
                valuation_column=valuation_column,
                include_missing_signal_day=include_missing_signal_day,
            )
    return db_path


def add_unrelated_table(db_path: Path) -> None:
    path = _validate_fixture_db_path(db_path)
    with duckdb.connect(str(path)) as conn:
        conn.execute("CREATE TABLE unrelated_notes(id INTEGER, note VARCHAR)")
        conn.execute(
            "INSERT INTO unrelated_notes VALUES (1, '不参与任何 DataRequirement')"
        )


def change_requested_market_cap(
    db_path: Path,
    *,
    value: float = 101.0,
) -> None:
    path = _validate_fixture_db_path(db_path)
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            """
            UPDATE finance_stock_valuation
            SET market_cap = ?
            WHERE day = DATE '2024-01-02'
              AND code = '000001.XSHE'
            """,
            [value],
        )


def _validate_tmp_path(tmp_path: Path) -> Path:
    base = Path(tmp_path).resolve()
    temp_root = Path(tempfile.gettempdir()).resolve()
    try:
        is_under_temp = base == temp_root or temp_root in base.parents
    except RuntimeError:
        is_under_temp = False
    if not is_under_temp:
        raise ValueError("canonical fixture 只能写入 tmp_path")
    base.mkdir(parents=True, exist_ok=True)
    return base


def _validate_fixture_db_path(db_path: Path) -> Path:
    path = Path(db_path).resolve()
    temp_root = Path(tempfile.gettempdir()).resolve()
    if path == temp_root or temp_root not in path.parents:
        raise ValueError("fixture 数据库必须位于系统临时目录")
    if path.name == "data.duckdb":
        raise ValueError("fixture helper 不允许操作 data.duckdb")
    if not path.is_file():
        raise ValueError(f"fixture 数据库不存在: {path}")
    return path


def _create_daily_price(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute(
        """
        CREATE TABLE daily_price(
            date DATE,
            code VARCHAR,
            open DOUBLE,
            close DOUBLE,
            paused BOOLEAN
        )
        """
    )
    conn.execute(
        """
        INSERT INTO daily_price VALUES
        ('2024-01-02', '000001.XSHE', 10.0, 10.2, false),
        ('2024-01-02', '000002.XSHE', 20.0, 20.1, false),
        ('2024-01-02', '000003.XSHE', 30.0, 30.1, false),
        ('2024-01-03', '000001.XSHE', 11.0, 11.1, false),
        ('2024-01-03', '000002.XSHE', 19.0, 19.1, false),
        ('2024-01-03', '000003.XSHE', 31.0, 31.1, false),
        ('2024-01-04', '000001.XSHE', 12.0, 12.1, false),
        ('2024-01-04', '000002.XSHE', 18.0, 18.1, false),
        ('2024-01-04', '000003.XSHE', 32.0, 32.1, false),
        ('2024-01-05', '000001.XSHE', 13.0, 13.1, false),
        ('2024-01-05', '000002.XSHE', 17.0, 17.1, false),
        ('2024-01-05', '000003.XSHE', 33.0, 33.1, false)
        """
    )


def _create_trading_calendar(conn: duckdb.DuckDBPyConnection, *, short_calendar: bool) -> None:
    conn.execute("CREATE TABLE trading_calendar(date DATE, market VARCHAR, is_open BOOLEAN)")
    if short_calendar:
        conn.execute(
            """
            INSERT INTO trading_calendar VALUES
            ('2024-01-02', 'cn_stock', true),
            ('2024-01-03', 'cn_stock', true)
            """
        )
        return
    conn.execute(
        """
        INSERT INTO trading_calendar VALUES
        ('2024-01-02', 'cn_stock', true),
        ('2024-01-03', 'cn_stock', true),
        ('2024-01-04', 'cn_stock', true),
        ('2024-01-05', 'cn_stock', true)
        """
    )


def _create_valuation(
    conn: duckdb.DuckDBPyConnection,
    *,
    valuation_column: str,
    include_missing_signal_day: bool,
) -> None:
    conn.execute(
        f"""
        CREATE TABLE finance_stock_valuation(
            day DATE,
            code VARCHAR,
            {valuation_column} DOUBLE,
            pb_ratio DOUBLE
        )
        """
    )
    rows = [
        ("2024-01-02", "000001.XSHE", 100.0, 1.1),
        ("2024-01-02", "000002.XSHE", 200.0, 1.2),
        ("2024-01-02", "000003.XSHE", 300.0, 1.3),
        ("2024-01-03", "000001.XSHE", 120.0, 1.2),
        ("2024-01-03", "000002.XSHE", 180.0, 1.1),
        ("2024-01-03", "000003.XSHE", 320.0, 1.4),
    ]
    if include_missing_signal_day:
        rows.append(("2024-01-04", "000001.XSHE", None, 1.5))
    conn.executemany(
        f"INSERT INTO finance_stock_valuation(day, code, {valuation_column}, pb_ratio) VALUES (?, ?, ?, ?)",
        rows,
    )
