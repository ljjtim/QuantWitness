from __future__ import annotations

from datetime import date

import duckdb
import pytest

from research_pipeline.data_plane import (
    SourceChangedError,
    build_logical_snapshot,
    probe_duckdb_source,
    require_source_unchanged,
)

from test_data_plane_provider_contract import _plan


def test_duckdb_revision_detects_observable_change(tmp_path):
    db = tmp_path / "source.duckdb"
    with duckdb.connect(str(db)) as connection:
        connection.execute("CREATE TABLE prices(date DATE, code VARCHAR)")
    before = probe_duckdb_source(
        db,
        allowed_root=tmp_path,
        object_name="prices",
        source_id="prices",
    )
    with duckdb.connect(str(db)) as connection:
        connection.execute("ALTER TABLE prices ADD COLUMN close DOUBLE")
    after = probe_duckdb_source(
        db,
        allowed_root=tmp_path,
        object_name="prices",
        source_id="prices",
    )
    with pytest.raises(SourceChangedError, match="读取期间"):
        require_source_unchanged(before, after)
    assert "不承诺" in before.to_dict()["limitation"]


def test_logical_snapshot_identity_ignores_physical_layout():
    plan = _plan()
    # 使用真实不可变 SourceRevision，物理压缩/分区不在其身份输入中。
    from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision

    source = SourceRevision(
        "bars",
        "duckdb",
        (SourceFileEvidence("source.duckdb", 10, 20),),
        "schema",
        "2025-01-10",
        "metadata",
    )
    first = build_logical_snapshot(
        plan,
        source_revisions=(source,),
        output_schema="date32,string,float64",
        provider_version="duckdb-provider-v1",
        compiler_version="sql-v1",
    )
    second = build_logical_snapshot(
        plan,
        source_revisions=(source,),
        output_schema="date32,string,float64",
        provider_version="duckdb-provider-v1",
        compiler_version="sql-v1",
    )
    assert first.logical_snapshot_id == second.logical_snapshot_id


@pytest.mark.parametrize("minute", [False, True])
def test_materialization_identity_separates_temporal_filter_semantics(minute):
    from types import SimpleNamespace
    from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
    from research_pipeline.data_plane.service import _implementation_versions

    plan = _plan()
    source = SourceRevision("bars", "duckdb", (SourceFileEvidence("source.duckdb", 10, 20),), "schema", "2025-01-10", "metadata")
    provider, compiler = _implementation_versions(SimpleNamespace(minute_dataset_semantics_hash="minute" if minute else None))
    old_provider = "duckdb-arrow-provider-minute-v2" if minute else "duckdb-arrow-provider-v1"
    old_compiler = "duckdb-parameterized-sql-minute-v2" if minute else "duckdb-parameterized-sql-v1"
    old = build_logical_snapshot(plan, source_revisions=(source,), output_schema="date32,string,float64", provider_version=old_provider, compiler_version=old_compiler)
    current = build_logical_snapshot(plan, source_revisions=(source,), output_schema="date32,string,float64", provider_version=provider, compiler_version=compiler)
    assert old.logical_snapshot_id != current.logical_snapshot_id
