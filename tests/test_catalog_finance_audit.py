from __future__ import annotations

from datetime import date
import json
from pathlib import Path
import subprocess
import sys

import duckdb
import pytest

from research_pipeline.catalog import (
    CatalogReferenceError,
    audit_cumulative_finance_semantics,
    compile_catalog,
    load_declarative_catalog,
)
from research_pipeline.catalog.finance_audit import _warnings_for_dataset


DATASET_ID = "fixture.income"


@pytest.fixture
def finance_catalog(tmp_path):
    definition = tmp_path / "finance.yaml"
    definition.write_text("""bundle_version: catalog-bundle-v1
coverage_slots:
  - {slot_id: income, decision: approved, target_ids: [fixture.income]}
policies:
  - {policy_id: available.fixture.v1, policy_type: availability, rules: {after: publication_date}}
  - {policy_id: drift.strict.v1, policy_type: schema_drift, rules: {schema_changed: reject}}
  - {policy_id: revision.none.v1, policy_type: revision, rules: {mode: none}}
datasets:
  - dataset_id: fixture.income
    market: cn_stock
    instrument_type: equity
    frequency: quarterly
    object_name: income_data
    primary_key: [fld_code, fld_report, fld_pub]
    event_time_field: fld_report
    available_time_policy: available.fixture.v1
    fields:
      - {field_id: fld_code, logical_name: fixture.code, physical_column: code, data_type: string, semantic_type: identifier, unit: dimensionless, nullable: false, availability_policy: available.fixture.v1}
      - {field_id: fld_report, logical_name: fixture.report, physical_column: statDate, data_type: date32, semantic_type: date, unit: day, nullable: false, availability_policy: available.fixture.v1}
      - {field_id: fld_pub, logical_name: fixture.pub, physical_column: pubDate, data_type: date32, semantic_type: date, unit: day, nullable: false, availability_policy: available.fixture.v1}
      - field_id: fld_revenue
        logical_name: fixture.operating_revenue
        physical_column: revenue
        data_type: decimal128
        semantic_type: financial
        unit: CNY
        nullable: true
        availability_policy: available.fixture.v1
        finance_semantics: {value_semantics: cumulative, publication_date: pubDate}
      - field_id: fld_profit
        logical_name: fixture.profit
        physical_column: profit
        data_type: float64
        semantic_type: financial
        unit: CNY
        nullable: true
        availability_policy: available.fixture.v1
        finance_semantics: {value_semantics: cumulative, publication_date: pubDate}
""", encoding="utf-8")
    source = load_declarative_catalog((definition,), allow_generated_approvals=True)
    release = tmp_path / "catalog-lock"
    catalog = compile_catalog(
        baseline=source.baseline, expected_baseline_hash=source.baseline.content_hash,
        manifest=source.manifest, contracts=source.contracts, decisions=source.decisions,
        release_root=release,
    )
    return catalog, release


def _write_finance_fixture(tmp_path, rows):
    database = tmp_path / "finance.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("""CREATE TABLE income_data (
            code VARCHAR, statDate DATE, pubDate DATE, revenue DECIMAL(18, 2), profit DOUBLE
        )""")
        if rows:
            connection.executemany("INSERT INTO income_data VALUES (?, ?, ?, ?, ?)", rows)
    return database


def _quarter_rows(quarters, instruments=10, year=2025, start=0):
    return [
        (f"{number:06d}.XSHE", date(year, month, day), publication, revenue, -month)
        for number in range(start, start + instruments)
        for (month, day, publication), revenue in zip((
            (3, 31, date(year, 4, 30)), (6, 30, date(year, 8, 30)),
            (9, 30, date(year, 10, 31)), (12, 31, date(year + 1, 3, 31)),
        ), quarters)
        if revenue is not None
    ]


@pytest.mark.parametrize(("quarters", "pairs", "expected"), [
    ((None, None, None, 400), 0, "pass"),
    ((100, 200, 300, 400), 10, "pass"),
    ((100, 100, 120, 100), 10, "warn"),
    ((100, 100, 100, 100), 10, "pass"),
])
def test_audit_distinguishes_annual_cumulative_and_lower_single_quarters(
    tmp_path, finance_catalog, quarters, pairs, expected,
):
    catalog, _ = finance_catalog
    database = _write_finance_fixture(tmp_path, _quarter_rows(quarters))
    result = audit_cumulative_finance_semantics(catalog, database=database)
    assert result["status"] == expected
    assert result["database_access"] == "read_only"
    assert result["catalog_hash"] == catalog.catalog_hash
    assert result["skipped_datasets"] == []
    checked, = result["checked_datasets"]
    field, = checked["fields"]
    assert field["field_id"] == "fld_revenue"
    assert field["total_company_years"] == 10
    assert field["multi_quarter_company_years"] == pairs
    assert field["comparable_pairs"] == pairs
    if expected == "warn":
        warning, = result["warnings"]
        assert warning["code"] == "possible_single_quarter_table_marked_cumulative"
        assert warning["dataset_id"] == DATASET_ID and warning["object_name"] == "income_data"
        assert warning["physical_column"] == "revenue"
        assert warning["q4_less_than_q3_count"] == 10 and warning["q4_less_than_q3_ratio"] == 1.0
        assert len(warning["examples"]) == 5
        assert warning["examples"][0] == ("000000.XSHE", 2025, 120.0, 100.0)
    else:
        assert result["warnings"] == []


def test_audit_sample_bounds_and_latest_publication_control_warning(tmp_path, finance_catalog):
    catalog, _ = finance_catalog
    rows = _quarter_rows((100, 100, 120, 100), instruments=12)
    rows += _quarter_rows((100, 100, 120, 100), year=2023)
    rows.extend((f"{number:06d}.XSHE", date(2025, 12, 31), date(2026, 4, 1), 150, 1)
                for number in range(4))
    database = _write_finance_fixture(tmp_path, rows)
    result = audit_cumulative_finance_semantics(catalog, database=database, dataset_ids=[DATASET_ID],
                                                sample_instruments=10, lookback_years=1)
    checked, = result["checked_datasets"]
    assert checked["first_report_year"] == 2024 and checked["max_report_year"] == 2025
    warning, = result["warnings"]
    assert warning["comparable_pairs"] == 10 and warning["q4_less_than_q3_count"] == 6
    assert warning["q4_less_than_q3_ratio"] == 0.6


@pytest.mark.parametrize(("lower", "comparable", "ratio", "expected"), [
    (4, 10, 0.40, "warn"),
    (1, 50, 0.02, "pass"),
    (3, 20, 0.15, "warn"),
    (3, 21, 0.1429, "pass"),
    (9, 9, 1.00, "pass"),
])
def test_audit_calibrates_revenue_warning_threshold(
    tmp_path, finance_catalog, lower, comparable, ratio, expected,
):
    catalog, _ = finance_catalog
    rows = _quarter_rows((100, 200, 300, 290), instruments=lower)
    rows += _quarter_rows((100, 200, 300, 400), instruments=comparable - lower, start=lower)
    database = _write_finance_fixture(tmp_path, rows)
    result = audit_cumulative_finance_semantics(catalog, database=database)
    assert result["status"] == expected
    field, = result["checked_datasets"][0]["fields"]
    assert field["is_revenue"] is True
    assert field["comparable_pairs"] == comparable
    assert field["q4_less_than_q3_count"] == lower and field["q4_less_than_q3_ratio"] == ratio
    assert [warning["field_id"] for warning in result["warnings"]] == (
        ["fld_revenue"] if expected == "warn" else []
    )


@pytest.mark.parametrize(("lower", "warns"), [(4, False), (6, True)])
def test_profit_warning_keeps_sixty_percent_threshold(lower, warns):
    dataset = {"dataset_id": DATASET_ID, "object_name": "income_data", "fields": [{
        "field_id": "fld_profit", "physical_column": "profit", "is_revenue": False,
        "comparable_pairs": 10, "q4_less_than_q3_count": lower,
        "q4_less_than_q3_ratio": lower / 10, "examples": [],
    }]}
    assert bool(list(_warnings_for_dataset(dataset))) is warns


def test_audit_empty_missing_and_invalid_selection(tmp_path, finance_catalog):
    catalog, _ = finance_catalog
    database = _write_finance_fixture(tmp_path, [])
    result = audit_cumulative_finance_semantics(catalog, database=database)
    assert result["status"] == "pass" and result["warnings"] == []
    assert result["checked_datasets"][0]["status"] == "empty"
    skipped = audit_cumulative_finance_semantics(catalog, database=database, environment="test")
    assert skipped["skipped_datasets"] == [{"dataset_id": DATASET_ID, "status": "skipped_no_binding"}]
    with pytest.raises(CatalogReferenceError, match="unknown.dataset"):
        audit_cumulative_finance_semantics(catalog, database=database, dataset_ids=["unknown.dataset"])
    with pytest.raises(ValueError, match="至少为 1"):
        audit_cumulative_finance_semantics(catalog, database=database, sample_instruments=0)


def test_catalog_audit_finance_cli_warns_with_zero_exit_and_leaves_database_unchanged(
    tmp_path, finance_catalog, monkeypatch,
):
    _, release = finance_catalog
    database = _write_finance_fixture(tmp_path, _quarter_rows((100, 100, 120, 100)))
    before = database.stat()
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1] / "src"))
    completed = subprocess.run([
        sys.executable, "-m", "research_pipeline", "catalog", "audit-finance",
        "--release", str(release), "--source", str(database), "--dataset-id", DATASET_ID, "--json",
    ], cwd=tmp_path, capture_output=True, encoding="utf-8", check=False)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    result = json.loads(completed.stdout)
    assert result["status"] == "pass" and result["data"]["status"] == "warn"
    assert result["data"]["warnings"][0]["dataset_id"] == DATASET_ID
    after = database.stat()
    assert (after.st_size, after.st_mtime_ns) == (before.st_size, before.st_mtime_ns)


def test_catalog_audit_finance_cli_supports_catalog_lock_data_db_aliases_and_summary(
    tmp_path, finance_catalog, monkeypatch,
):
    _, release = finance_catalog
    database = _write_finance_fixture(tmp_path, _quarter_rows((100, 100, 120, 100)))
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1] / "src"))
    completed = subprocess.run([
        sys.executable, "-m", "research_pipeline", "catalog", "audit-finance",
        "--catalog-lock", str(release), "--data-db", str(database),
        "--dataset-id", DATASET_ID, "--summary",
    ], cwd=tmp_path, capture_output=True, encoding="utf-8", check=False)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    result = json.loads(completed.stdout)
    summary = result["summary"]
    assert summary["command_status"] == "pass"
    assert summary["audit_status"] == "warn"
    assert summary["checked_dataset_count"] == 1
    assert summary["skipped_dataset_count"] == 0
    assert summary["warning_count"] == 1
