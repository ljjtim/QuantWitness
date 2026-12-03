"""序列准备保持处理器字段、索引和标签边界。"""
import numpy as np
import pandas as pd
import pytest
from research_pipeline.research.modeling.gru import processed_dataset
from research_pipeline.research.modeling.sequence import qlib_sequence_dataset
from test_qlib_sequence_windows import plan, COLUMNS


def test_processors_receive_all_fields_and_cannot_mutate_window_input():
    windows = plan()
    before = windows.context.copy(deep=True)
    ids = ['A2','B2','A5','B5']
    endpoints = windows.targets.set_index('sample_id').loc[ids]
    frame = endpoints.reset_index()
    frame['target'] = [1.,2.,3.,4.]
    for column in COLUMNS:
        frame[column] = 1.
    class Infer:
        def __call__(self, data):
            assert list(data['feature'].columns) == list(COLUMNS)
            data.loc[:, ('feature', COLUMNS[0])] += 7
            return data
    class Learn:
        def __call__(self, data):
            assert 'feature' in data.columns.get_level_values(0)
            data.loc[:, ('label','target')] += data[('feature',COLUMNS[1])]
            return data
    dataset = processed_dataset(windows, processors={'infer':[Infer()], 'learn':[Learn()]}, segments={'train':ids[:2],'valid':ids[2:]}, label_frame=frame)
    pd.testing.assert_frame_equal(windows.context, before)
    data = dataset.handler.fetch(col_set=['feature','label'])
    assert data.loc[(pd.Timestamp('2024-01-04'),'A'),('label','target')] == 2.
    assert data.loc[(pd.Timestamp('2024-01-04'),'A'),('feature',COLUMNS[0])] == 27.


def test_transformed_source_kept_unchanged_and_prediction_labels_absent():
    windows = plan()
    values = windows.context.set_index(['observation_session','entity_id'])[list(COLUMNS)].astype(float)
    before = values.copy(deep=True)
    dataset = qlib_sequence_dataset(windows, segments={'test':['B7','A7']}, transformed_features=values)
    pd.testing.assert_frame_equal(values,before)
    data = dataset.handler.fetch(col_set=['feature','label'])
    assert data['label'].isna().all().all()


def test_train_matrix_processor_mutation_does_not_change_source():
    from research_pipeline.research.modeling.inputs import qlib_matrix
    frame = pd.DataFrame({'entity_id':['A','B'], 'observation_session':[pd.Timestamp('2024-01-02').date()]*2,
                          'sample_id':['A0','B0'], 'target':[1.,2.], 'x':[3.,4.], 'y':[5.,6.]})
    before = frame.copy(deep=True)
    matrix = qlib_matrix(frame, ('x','y'), label=True)
    matrix.loc[:, ('feature','x')] = -99.
    matrix.loc[:, ('label','target')] = -88.
    pd.testing.assert_frame_equal(frame,before)


def test_internal_fit_inputs_are_destroyed_before_model_initialization(tmp_path, monkeypatch):
    import weakref
    import inspect
    from research_pipeline.research.modeling import qlib as module, gru
    from test_qlib_gru_integration import inputs
    train, valid, _, windows, candidate = inputs()
    combined = pd.concat([train, valid], ignore_index=True)
    original = module._matrix
    references = []
    def matrix(frame, *args, **kwargs):
        references.append(weakref.ref(frame))
        return original(frame, *args, **kwargs)
    class Verified(Exception):
        pass
    def dataset_ready(dataset, candidate):
        assert len(references) == 2
        assert all(reference() is None for reference in references)
        raise Verified()
    monkeypatch.setattr(module, '_matrix', matrix)
    monkeypatch.setattr(gru, 'model_dataset', dataset_ready)
    with pytest.raises(Verified):
        module.fit_bundle(None, None, candidate=candidate, feature_columns=windows.feature_columns,
            output_root=tmp_path, bundle_path='bundle', root_seed=7, fit_scope_ref='scope',
            sequence_context=windows, _fit_input=(combined, np.arange(len(train)), np.arange(len(train),len(combined))))


def test_internal_and_external_fit_inputs_are_mutually_exclusive(tmp_path):
    from research_pipeline.research.modeling.qlib import fit_bundle, QlibModelError
    with pytest.raises(QlibModelError, match='不能与外部'):
        fit_bundle(pd.DataFrame(), pd.DataFrame(), candidate={}, feature_columns=(),
            output_root=tmp_path, bundle_path='bundle', root_seed=1, fit_scope_ref='scope',
            _fit_input=(pd.DataFrame(), [], []))
