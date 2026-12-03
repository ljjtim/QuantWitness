"""拟合入口有界验收全期审计，不常驻审计行。"""
import pandas as pd
import pytest
from research_pipeline.research.dataframe_budget import PandasFrameBudget
from research_pipeline.research.modeling.inputs import ModelMainlineError
from research_pipeline.research.validation.splits import build_walk_forward
from research_pipeline.research.validation.fit_audit import issue_fit_scope
from research_pipeline.runtime import walk_forward_model_execution as runtime
from test_walk_forward_model_mainline import _samples


def fixture(tmp_path):
    samples, sessions = _samples()
    source = samples[['sample_id','observation_time','decision_time','label_start_time','label_end_time','label_available_time']].rename(columns={'label_start_time':'label_start','label_end_time':'label_end'})
    split = build_walk_forward(source, calendar=sessions, train_sessions=30, validation_sessions=10, test_sessions=8, step_sessions=8, embargo_sessions=0, expanding=True)
    metadata = runtime._write_artifact(tmp_path/'split', {'split_audit':split.audit}, status='model_split_succeeded', extra={'split_manifest':runtime._split_payload(split)})
    return split, metadata


def test_fit_manifest_streams_audit_and_preserves_scope(tmp_path, monkeypatch):
    original, metadata = fixture(tmp_path)
    budget = PandasFrameBudget(32*1024**2)
    monkeypatch.setattr(runtime, '_load_table', lambda *a, **k: pytest.fail('不得常驻全期审计'))
    restored = runtime._verified_fit_split_manifest(tmp_path/'split', metadata, budget)
    assert restored.audit.empty
    assert budget.retained_bytes == 0
    assert runtime._split_payload(restored) == runtime._split_payload(original)
    from types import SimpleNamespace
    seed = SimpleNamespace(manifest_hash='seed', require_components=lambda components: None)
    arguments = dict(component_id='model', component_kind='transformer', fold_id=original.folds[0].fold_id, input_columns=('x1','x2'), parameters={}, code_hash='code', environment_hash='environment', seed_manifest=seed)
    assert issue_fit_scope(split_manifest=restored, **arguments) == issue_fit_scope(split_manifest=original, **arguments)


def test_fit_rejects_changed_audit_before_scope_or_model(tmp_path):
    _, metadata = fixture(tmp_path)
    path = tmp_path/'split/split_audit/part-00000.parquet'
    changed = pd.read_parquet(path)
    changed.loc[0,'role'] = 'test'
    changed.to_parquet(path,index=False)
    with pytest.raises(ModelMainlineError, match='漂移'):
        runtime._verified_fit_split_manifest(tmp_path/'split',metadata,PandasFrameBudget(32*1024**2))
