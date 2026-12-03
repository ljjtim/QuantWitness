"""归档逐决策版本来源保留隐藏时态字段与历史可见性。"""
from dataclasses import replace

import pyarrow as pa
import pytest

from research_pipeline.catalog import (
    ApprovalDecision, PhysicalBindingContract, compile_catalog,
)
from synthetic_catalog_fixture import (
    load_synthetic_compiled_catalog,
    load_synthetic_declarative_catalog,
)
from research_pipeline.data_plane import (
    DataPlaneExecutionBudget, build_dataset_artifact_ref, build_logical_snapshot,
    publish_parquet_snapshot,
)
from research_pipeline.data_plane.archived_inputs import (
    ArchivedInputInspector, admit_archived_queries, materialize_archived_inputs,
    require_archived_plan_equivalent,
)
from research_pipeline.data_plane.dataset_artifacts import ArtifactResolver
from research_pipeline.data_plane.errors import SnapshotIntegrityError
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
from test_temporal_query_selection_regressions import (
    _artifact_rows, _forecast_plan, _forecast_rows, PROFIT,
)


def _case(tmp_path):
    original = _forecast_plan()
    # 直接封存完整版本事实，让归档测试不依赖数据库物化。
    rows = _forecast_rows()
    columns = dict(original.columns)
    types = {'string': pa.string(), 'date32': pa.date32(), 'int64': pa.int64(),
             'decimal128': pa.decimal128(38, 18), 'timestamp': pa.timestamp('us')}
    schema = pa.schema([(field, types[dict(original.field_types)[field]])
                        for field in original.temporal_selection.required_scan_fields])
    table = pa.table({field: [row[columns[field]] for row in rows]
                      for field in original.temporal_selection.required_scan_fields}, schema=schema)
    revision = SourceRevision(
        'fixture', 'parquet', (SourceFileEvidence('synthetic.arrow', 10, 20),),
        'schema', '2025-01-31', 'metadata',
    )
    logical = build_logical_snapshot(
        original, source_revisions=(revision,), output_schema=table.schema,
        provider_version='synthetic-arrow-v1', compiler_version='synthetic-v1',
    )
    root = tmp_path / 'source'
    snapshot = publish_parquet_snapshot(
        batches=table.to_batches(max_chunksize=1), schema=table.schema, plan=original,
        logical_snapshot=logical, root=root, temporal_source=True,
    )
    dataset = ArtifactResolver(root, max_batch_rows=2).resolve(
        build_dataset_artifact_ref(snapshot, allowed_root=root),
    )
    reference = dataset._reference
    entry = {'kind': 'dataset', 'original_plan': original.to_dict(),
             'root': str(tmp_path / 'source'), 'reference': reference.to_dict(),
             'binding_id': 'archive.temporal.test'}
    observer = ArchivedInputInspector(entry, source_profile='archive_temporal_test',
        environment=original.environment, object_name=original.object_name)
    inventory = observer.observe_current_schema(original.object_name)
    fields = load_synthetic_compiled_catalog().datasets[original.query.dataset_id]['fields']
    binding = PhysicalBindingContract('archive.temporal.test', 1,
        original.query.dataset_id, original.query.dataset_version,
        'archive_temporal_test', original.environment, original.object_name,
        inventory.schema_revision, 'drift.strict.v1',
        {field: ({'kind': 'direct', 'column': field} if field in original.temporal_selection.required_scan_fields
                 else {'kind': 'missing_evidence', 'reason': '未封存字段'}) for field in fields})
    declaration = load_synthetic_declarative_catalog()
    decision = ApprovalDecision('physical_binding', binding.binding_id,
        binding.content_hash, 'approved', '合成时态归档验收', (), 'test', '2026-10-09T00:00:00Z')
    catalog = compile_catalog(baseline=declaration.baseline,
        expected_baseline_hash=declaration.baseline.content_hash,
        manifest=declaration.manifest, contracts=(*declaration.contracts, binding),
        decisions=(*declaration.decisions, decision), release_root=tmp_path / 'catalog')
    manifest = {'contract_version': 'archived-input-manifest-v1', 'requests': {'input': entry}}
    return original, catalog, manifest


def test_temporal_archive_preserves_hidden_revision_and_pit(tmp_path, monkeypatch):
    original, catalog, manifest = _case(tmp_path)
    import duckdb
    def forbidden(*args, **kwargs):
        raise AssertionError('归档准入和物化不得连接数据库')
    monkeypatch.setattr(duckdb, 'connect', forbidden)
    budget = DataPlaneExecutionBudget(1024 ** 3, 0, 1)
    admitted, estimates, _ = admit_archived_queries({'input': original.query},
        catalog=catalog, execution_budgets={'input': budget}, manifest=manifest)
    bundle, verified = materialize_archived_inputs(manifest=manifest,
        admitted_plans=admitted, execution_estimates=estimates,
        execution_budget=budget, artifact_root=tmp_path / 'output')
    assert verified['input']['temporal_source'] is True
    assert verified['input']['row_count'] == 3
    from research_pipeline.data_plane.dataset_artifacts import DatasetArtifactRef
    reference = DatasetArtifactRef.from_dict(bundle['references']['input'])
    dataset = ArtifactResolver(tmp_path / 'output').resolve(reference)
    assert tuple(dataset.schema.names) == original.temporal_selection.required_scan_fields
    assert len(dataset.schema.names) > len(original.query.field_ids)
    assert float(_artifact_rows(dataset, admitted['input'])[0][PROFIT]) == -10.0
    assert float(_artifact_rows(dataset, admitted['input'], cutoff='2025-01-30T16:00:00+08:00')[0][PROFIT]) == 20.0
    repeated, _ = materialize_archived_inputs(manifest=manifest,
        admitted_plans=admitted, execution_estimates=estimates,
        execution_budget=budget, artifact_root=tmp_path / 'output')
    assert repeated == bundle


def test_temporal_archive_rejects_changed_decision_clock(tmp_path):
    original, _, _ = _case(tmp_path)
    changed = replace(original, temporal_selection=original.temporal_selection.bind_consumer_time('2025-01-30T16:00:00+08:00'))
    with pytest.raises(SnapshotIntegrityError, match='时态选择合同改变'):
        require_archived_plan_equivalent(original, changed)
