"""逐fold读取与全工件数值、窗口成员和来源校验保持一致。"""
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
from research_pipeline.research.dataframe_budget import PandasFrameBudget
import research_pipeline.runtime.walk_forward_model_execution as runtime
from research_pipeline.research.modeling.gru import bind_windows
from test_qlib_sequence_runtime import source,split,BUDGET


def test_fold_projection_matches_full_windows_and_skips_unrelated_rows(tmp_path):
    source(tmp_path);_,_,parameters=source(tmp_path);split(tmp_path,parameters)
    root=tmp_path/'split';metadata=runtime._read_artifact_metadata(root)
    full_budget=PandasFrameBudget(BUDGET)
    full=runtime.load_runtime_windows(root,metadata,full_budget,runtime._load_table)
    samples,_=runtime._load_table(root,'samples',frame_budget=full_budget)
    fold=metadata['split_manifest']['folds'][0]
    ids=fold['validation_ids']
    expected_frame=samples[samples.sample_id.isin(ids)].copy()
    expected=bind_windows(full,expected_frame,full.feature_columns,full.step_len)
    budget=PandasFrameBudget(BUDGET);reader=runtime._fold_reader(root,metadata,budget)
    actual_frame=reader.samples(ids);actual=reader.windows(ids)
    assert set(actual.targets.sample_id)==set(ids)
    assert len(actual.context)<len(full.context)
    pd.testing.assert_frame_equal(actual_frame.reset_index(drop=True),expected_frame.reset_index(drop=True))
    pd.testing.assert_frame_equal(actual.members.reset_index(drop=True),expected.members.reset_index(drop=True))
    assert set(actual.context.context_index)==set(expected.context.context_index)
    assert actual.calendar_sessions==full.calendar_sessions
    reader.release_windows(actual);budget.release_frame(actual_frame)
    assert budget.retained_bytes==0


def test_fold_reader_rejects_drift_even_in_unrequested_future_rows(tmp_path):
    _,_,parameters=source(tmp_path);split(tmp_path,parameters)
    root=tmp_path/'split';metadata=runtime._read_artifact_metadata(root)
    path=root/'samples/part-00000.parquet';frame=pd.read_parquet(path);frame.loc[frame.index[-1],'target']=12345.
    frame.to_parquet(path,index=False)
    reader=runtime._fold_reader(root,metadata,PandasFrameBudget(BUDGET))
    with pytest.raises(runtime.ModelMainlineError,match='漂移'):
        reader.samples(metadata['split_manifest']['folds'][0]['train_ids'])


def test_fold_generator_releases_previous_frame_and_reuses_metadata(tmp_path, monkeypatch):
    import weakref
    from research_pipeline.runtime import walk_forward_model_execution as model
    from test_model_fit_parallel import _prepare_split
    _prepare_split(tmp_path)
    metadata = model._read_artifact_metadata(tmp_path/'split')
    budget = model.PandasFrameBudget(128*1024**2)
    original = model._fold_reader
    references = []
    def reader(root, actual_metadata, actual_budget):
        assert actual_metadata is metadata
        result = original(root, actual_metadata, actual_budget)
        original_samples = result.samples
        def samples(ids, **kwargs):
            assert all(reference() is None for reference in references)
            frame = original_samples(ids, **kwargs)
            references.append(weakref.ref(frame))
            return frame
        result.samples = samples
        return result
    monkeypatch.setattr(model, '_fold_reader', reader)
    monkeypatch.setattr(model, '_read_artifact_metadata', lambda *a, **k: pytest.fail('入口元数据不得重复解析'))
    iterator = model._fold_frames(tmp_path/'split', 'validation', budget, metadata=metadata)
    first = next(iterator)
    first_ref = weakref.ref(first)
    del first
    second = next(iterator)
    assert first_ref() is None
    del second
    iterator.close()
    assert all(reference() is None for reference in references)


def test_fold_reader_batches_before_filter_and_keeps_physical_order(tmp_path,monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pyarrow.dataset as ds
    from research_pipeline.runtime.model_fold_inputs import FoldInputReader
    root=tmp_path/'source';root.mkdir()
    paths=[]
    for part,ids in enumerate(([8,1,7,2],[6,3,5,4])):
        path=root/f'{part}.parquet'
        pq.write_table(pa.table({'sample_id':[str(value) for value in ids],'value':ids}),path,row_group_size=4)
        paths.append(path)
    checked=[]
    reader=FoldInputReader(root,{},PandasFrameBudget(BUDGET),lambda *a:paths,lambda *a:checked.append(a[1]))
    monkeypatch.setattr(ds,'dataset',lambda *a,**k:pytest.fail('不得使用整行组Dataset筛选'))
    frame=reader.table('samples',predicate=ds.field('value')>=4)
    assert frame.value.tolist()==[8,7,6,5,4]
    assert frame.sample_id.tolist()==['8','7','6','5','4']
    reader.budget.release_frame(frame)
    empty=reader.table('samples',predicate=ds.field('value')>99)
    assert empty.empty and list(empty)==['sample_id','value']
    assert str(empty.value.dtype)=='int64'
    assert checked==['samples']
    reader.budget.release_frame(empty)
    assert reader.budget.retained_bytes==0
