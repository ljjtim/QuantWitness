"""D-01 唯一列式物化入口及旧共享链退役验收。"""

from dataclasses import replace
from pathlib import Path
import re

import duckdb

from research_pipeline.data_plane import (
    ArtifactResolver, DuckDBColumnarProvider, QueryPurpose,
    build_dataset_artifact_ref, build_logical_snapshot, publish_parquet_snapshot,
)
from research_pipeline.data_plane.revision import probe_duckdb_source
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry

from test_data_plane_provider_contract import _execution_budget, _execution_estimate, _plan, _rows


def test_no_production_or_public_reference_to_legacy_materializer():
    root = Path(__file__).resolve().parents[1]
    retired = {
        "materialize_plan", "ArtifactKey", "ArtifactLevel", "ContentAddressedCache",
        "ReuseCoordinator", "DataPlaneHandoff", "verify_handoff", "build_pit_panel",
        "build_universe_mask", "build_matrix", "TimeRange", "artifact_key_from_dict",
        "validate_cache_artifact", "CacheIntegrityError", "PanelArtifact", "MatrixArtifact",
        "UniverseMaskArtifact", "ParameterKind",
    }
    pattern = re.compile(r"\b(?:" + "|".join(sorted(retired)) + r")\b")
    paths = [*root.joinpath("src").rglob("*.py"), *root.joinpath("examples").rglob("*.py"),
             root / "README.md", *root.joinpath("docs").rglob("*.md")]
    for path in paths:
        assert pattern.search(path.read_text(encoding="utf-8")) is None, path
    for name in ("cache", "shared", "handoff", "codec"):
        assert not (root / "src/research_pipeline/data_plane" / f"{name}.py").exists()
    definition = build_mainline_operator_registry().require_operator("data.columnar.materialize", "1.0.0")
    assert definition.operator_id == "data.columnar.materialize"
    from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest
    implementation = build_mainline_operator_manifest().require_operator("data.columnar.materialize", "1.0.0")
    assert implementation.implementation_ref.symbol_name == "materialize_dataset_plan"


def test_formal_columnar_snapshot_replaces_shared_matrices_with_streaming_references(tmp_path):
    source = tmp_path / "source.duckdb"
    rows = _rows()
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE daily_price_unadjusted(date DATE, code VARCHAR, close DOUBLE)")
        for idx in range(len(rows["date"])):
            connection.execute(
                "INSERT INTO daily_price_unadjusted VALUES (?, ?, ?)",
                [rows["date"][idx], rows["code"][idx], rows["close"][idx]],
            )
    identities = []
    for purpose in (QueryPurpose.FEATURE, QueryPurpose.LABEL):
        plan = _plan()
        plan = replace(plan, query=replace(plan.query, purpose=purpose))
        budget = _execution_budget()
        root = tmp_path / purpose.value
        revision = probe_duckdb_source(
            source,
            allowed_root=tmp_path,
            object_name=plan.object_name,
            source_id="fixture",
        )
        with DuckDBColumnarProvider(source).open_stream(
            plan, execution_budget=budget, execution_estimate=_execution_estimate(plan, budget),
            scratch_root=tmp_path / "scratch",
        ) as stream:
            logical = build_logical_snapshot(plan, source_revisions=(revision,), output_schema=stream.schema,
                                             provider_version="duckdb-v1", compiler_version="columnar-v1")
            snapshot = publish_parquet_snapshot(batches=stream, schema=stream.schema, plan=plan,
                                                logical_snapshot=logical, root=root)
        reference = build_dataset_artifact_ref(snapshot, allowed_root=root)
        dataset = ArtifactResolver(root, max_batch_rows=1).resolve(reference)
        batches = list(dataset.iter_batches(columns=("fld_equity_daily_close",), batch_size=1))
        assert len(batches) == 3 and max(batch.num_rows for batch in batches) == 1
        assert [batch.column(0)[0].as_py() for batch in batches] == [10., 12., 11.]
        assert not (root / "cache").exists()
        identities.append(reference.physical_snapshot_id)
    assert identities[0] != identities[1]
