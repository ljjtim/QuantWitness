"""模型输入运行交接保留原封口内容和完成来源。"""
import json
import sys
from types import ModuleType
import pytest
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.model_import import execute_model_import_artifacts
from research_pipeline.runtime.errors import RuntimeIntegrityError


def sources(tmp_path):
    root=tmp_path/'source';store=ExternalArtifactStore(root/'external-artifacts');commits={}
    for port,kind in [('splits','research.model-split-manifest.v2'),('models','research.model-fits.v2')]:
        staging=store.prepare();(staging/'artifact-metadata.json').write_text(json.dumps({'source':'original','port':port}))
        commits[port]=store.commit(staging,artifact_name=port,artifact_type=kind)
    return root,store,commits


def test_runtime_imports_both_verified_artifacts_without_changing_source(tmp_path,monkeypatch):
    root,store,commits=sources(tmp_path)
    before={str(p.relative_to(root)):p.read_bytes() for p in root.rglob('*') if p.is_file()}
    called=[]
    verifier=ModuleType('research_pipeline.runtime.model_import_source')
    verifier.verify_completed_model_source=lambda value:called.append(value)
    monkeypatch.setitem(sys.modules,verifier.__name__,verifier)
    manifest={'source_run_id':'source-run','source_fit_node_id':'fit','source_record':{'status':'failed'},'fit_execution':{'diagnostics':[{'error_code':'resource_exceeded','failure_context':{'exceeded':{'memory_bytes':{'actual':1510,'limit':1288}}}}]},'source_run_root':str(root),'split_commit':commits['splits'].to_dict(),'fit_commit':commits['models'].to_dict()}
    target=ExternalArtifactStore(tmp_path/'target/external-artifacts')
    outputs=execute_model_import_artifacts(source_manifest=json.dumps(manifest),external_store=target)
    assert len(called)==1
    for port,commit in commits.items():
        assert outputs.values[port].external_commit==commit
        assert target.verify(commit.semantic_hash)==commit
    assert outputs.completion_metadata.fidelity=='source_training_preserved'
    assert any('1510' in value and '1288' in value for value in outputs.completion_metadata.limitations)
    assert {str(p.relative_to(root)):p.read_bytes() for p in root.rglob('*') if p.is_file()}==before


def test_source_rejection_happens_before_any_import(tmp_path,monkeypatch):
    verifier=ModuleType('research_pipeline.runtime.model_import_source')
    def reject(value):raise RuntimeIntegrityError('来源不完整')
    verifier.verify_completed_model_source=reject
    monkeypatch.setitem(sys.modules,verifier.__name__,verifier)
    target=ExternalArtifactStore(tmp_path/'target')
    monkeypatch.setattr(target,'import_verified',lambda *a:pytest.fail('来源拒绝后不得交接'))
    with pytest.raises(RuntimeIntegrityError,match='来源不完整'):
        execute_model_import_artifacts(source_manifest={},external_store=target)


def test_runtime_imports_published_result_without_run_root_and_predicts_identically(tmp_path):
    import numpy as np
    import pandas as pd
    from research_pipeline.platform.immutable_files import remove_tree
    from research_pipeline.research.modeling.qlib import predict_bundle
    from research_pipeline.runtime.model_import_source import freeze_completed_model_source
    from test_model_import_source import _publish_self_contained_model_result
    from test_qlib_model_integration import synthetic_samples

    run_root, result_root, bundle, directory, _, fit_commit = _publish_self_contained_model_result(tmp_path)
    orig_fit_root = run_root / "external-artifacts" / "objects" / fit_commit.semantic_hash
    orig_row = pd.read_parquet(orig_fit_root / "models").iloc[0].to_dict()
    samples, _ = synthetic_samples()
    frame = samples.iloc[500:550]
    expected_pred = predict_bundle(orig_fit_root, orig_row, frame)

    remove_tree(run_root)
    manifest = freeze_completed_model_source({
        "source_result_directory": str(directory),
        "source_result_store": str(result_root),
    })
    target = ExternalArtifactStore(tmp_path / "new-run" / "external-artifacts")
    outputs = execute_model_import_artifacts(source_manifest=manifest, external_store=target)

    imported_fit = outputs.values["models"].external_commit
    imported_split = outputs.values["splits"].external_commit
    assert imported_fit.files == manifest["fit_files"]
    assert imported_split.files == manifest["split_files"]
    assert bundle.result_id in outputs.completion_metadata.limitations[0]

    imported_fit_root = target.objects_root / imported_fit.semantic_hash
    imported_row = pd.read_parquet(imported_fit_root / "models").iloc[0].to_dict()
    actual_pred = predict_bundle(imported_fit_root, imported_row, frame)
    np.testing.assert_array_equal(actual_pred, expected_pred)
