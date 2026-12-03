"""正式评分及选择消费生产证明，与完整记录验收路径保持相同结果。"""
import inspect
import shutil

import pandas as pd

from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification, activate_artifact_verification,
)
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.logical_table_verification import (
    bind_verified_table_input, register_produced_tables,
)
import research_pipeline.runtime.walk_forward_model_execution as runtime
from test_model_fit_parallel import _prepare_split


BUDGET = 256 * 1024**2


def _seal(store, directory, name, kind):
    staging = store.prepare()
    shutil.copytree(directory, staging, dirs_exist_ok=True)
    commit = store.commit(staging, artifact_name=name, artifact_type=kind)
    return store.objects_root / commit.semantic_hash, commit


def test_real_metrics_and_selection_reuse_proof_without_input_record_encoding(tmp_path, monkeypatch):
    _, parameters = _prepare_split(tmp_path, candidate_alphas=(0.1,))
    runtime.execute_model_fit_artifact(split_root=tmp_path/'split', parameters=parameters,
        output_root=tmp_path/'fit', root_seed=7, max_memory_bytes=BUDGET)
    runtime.execute_model_predict_artifact(split_root=tmp_path/'split', model_root=tmp_path/'fit',
        output_root=tmp_path/'predict', max_memory_bytes=BUDGET)
    runtime.execute_model_fold_metrics_artifact(prediction_root=tmp_path/'predict', model_root=tmp_path/'fit',
        parameters=parameters, output_root=tmp_path/'baseline-metrics', max_memory_bytes=BUDGET)
    runtime.execute_model_selection_artifact(metrics_root=tmp_path/'baseline-metrics',
        split_root=tmp_path/'split', model_root=tmp_path/'fit', parameters=parameters,
        output_root=tmp_path/'baseline-selection', max_memory_bytes=BUDGET)

    session = RunScopedArtifactVerification('real-consumers')
    store = ExternalArtifactStore(tmp_path/'external', verification_session=session)
    sealed = {}
    for directory, name, kind in [('split','splits','research.model-split-manifest.v2'),
            ('fit','models','research.model-fits.v2'),
            ('predict','predictions','research.model-validation-predictions.v2')]:
        sealed[directory] = _seal(store, tmp_path/directory, name, kind)
    original_records = runtime._records
    input_encoding = []
    def records(frame):
        caller = inspect.currentframe().f_back.f_code.co_name
        if caller not in {'_write_artifact', '_write_partitioned_artifact', 'write_partition'}:
            input_encoding.append(caller)
            raise AssertionError('正式消费者不应重新编码已经证明的输入记录: '+caller)
        return original_records(frame)
    monkeypatch.setattr(runtime, '_records', records)
    with activate_artifact_verification(session):
        for root, commit in sealed.values():
            register_produced_tables(session, root, commit)
            bind_verified_table_input(root, commit)
        runtime.execute_model_fold_metrics_artifact(prediction_root=sealed['predict'][0], model_root=sealed['fit'][0],
            parameters=parameters, output_root=tmp_path/'proven-metrics', max_memory_bytes=BUDGET)
        metrics, commit = _seal(store, tmp_path/'proven-metrics', 'metrics', 'research.model-fold-metrics.v2')
        register_produced_tables(session, metrics, commit)
        bind_verified_table_input(metrics, commit)
        runtime.execute_model_selection_artifact(metrics_root=metrics, split_root=sealed['split'][0],
            model_root=sealed['fit'][0], parameters=parameters,
            output_root=tmp_path/'proven-selection', max_memory_bytes=BUDGET)
    assert input_encoding == []
    for phase in ('metrics', 'selection'):
        for table in sorted((tmp_path/('baseline-'+phase)).iterdir()):
            if table.is_dir():
                expected = pd.read_parquet(table)
                actual = pd.read_parquet(tmp_path/('proven-'+phase)/table.name)
                pd.testing.assert_frame_equal(actual, expected)
