from __future__ import annotations

import duckdb
import pytest

from research_pipeline.catalog import (
    CatalogReferenceError,
    ApprovalDecision,
    CatalogDriftError,
    DuckDBSourceInspector,
    ParquetSourceInspector,
    PhysicalBindingContract,
    PolicyContract,
    evaluate_current_drift,
    require_approval,
)


def _create_db(path, *, extra=False):
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE TABLE prices(date DATE, code VARCHAR, close DOUBLE)")
        if extra:
            connection.execute("ALTER TABLE prices ADD COLUMN volume BIGINT")


def test_duckdb_discovery_is_stable_and_read_only(tmp_path):
    path = tmp_path / "source.duckdb"
    _create_db(path)
    inspector = DuckDBSourceInspector(path, source_profile="source", environment="test")
    first = inspector.observe_current_schema("prices")
    second = inspector.observe_current_schema("prices")
    assert first.schema_revision == second.schema_revision
    assert [item.name for item in first.columns] == ["date", "code", "close"]
    assert all(item.nullable for item in first.columns)


def test_parquet_discovery_reads_schema(tmp_path):
    db = tmp_path / "build.duckdb"
    parquet = tmp_path / "prices.parquet"
    with duckdb.connect(str(db)) as connection:
        connection.execute("CREATE TABLE prices AS SELECT DATE '2026-01-01' date, 'x' code, 1.0 AS \"close\"")
        escaped = str(parquet).replace("'", "''")
        connection.execute(f"COPY prices TO '{escaped}' (FORMAT PARQUET)")
    inventory = ParquetSourceInspector(parquet, source_profile="snapshot", environment="test").observe_current_schema()
    assert [item.name for item in inventory.columns] == ["date", "code", "close"]


def test_drift_reobserves_current_schema_and_rejects_stale_shape(tmp_path):
    path = tmp_path / "source.duckdb"
    _create_db(path)
    inspector = DuckDBSourceInspector(path, source_profile="source", environment="test")
    initial = inspector.observe_current_schema("prices")
    policy = PolicyContract("drift.strict.v1", 1, "schema_drift", {"schema_changed": "reject"})
    binding = PhysicalBindingContract("prices.v1", 1, "prices", 1, "source", "test", "prices", initial.schema_revision, policy.policy_id, {"date": "date"})
    _, attestation = evaluate_current_drift(catalog_hash="catalog", binding=binding, policy=policy, inventory=initial)
    assert attestation.passed
    with duckdb.connect(str(path)) as connection:
        connection.execute("ALTER TABLE prices ADD COLUMN volume BIGINT")
    changed = inspector.observe_current_schema("prices")
    with pytest.raises(CatalogDriftError, match="schema drift"):
        evaluate_current_drift(catalog_hash="catalog", binding=binding, policy=policy, inventory=changed)


def test_approval_is_bound_to_exact_payload_hash():
    decision = ApprovalDecision("binding", "b1", "h1", "approved", "review", (), "tim", "2026-07-13T00:00:00Z")
    require_approval(decision, target_kind="binding", target_id="b1", target_hash="h1")
    with pytest.raises(CatalogReferenceError, match="缺少匹配"):
        require_approval(decision, target_kind="binding", target_id="b1", target_hash="h2")
