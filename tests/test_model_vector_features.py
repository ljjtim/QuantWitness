"""向量Feature与标量值等价，缺数值和结构缺项分别处理。"""
import json
import numpy as np
from test_walk_forward_model_mainline import _seal_fixture
import pandas as pd
import pyarrow.parquet as pq
import pytest
from research_pipeline.research.modeling.inputs import assemble_daily_feature_context,ModelMainlineError
from research_pipeline.research.dataframe_budget import PandasFrameBudget
import research_pipeline.runtime.walk_forward_model_execution as runtime


def fixture():
    scalar=[];vector=[]
    for code in ('A','B'):
        for day in pd.bdate_range('2024-01-02',periods=3):
            common=dict(entity_id=code,observation_session=day.date(),observation_time=day.tz_localize('UTC'),available_time=(day+pd.Timedelta(hours=1)).tz_localize('UTC'),window_sessions=61,status='ok',lineage_hash='source')
            values=[1.,np.nan if code=='B' else 2.]
            vector.append(dict(common,feature_id='vector',value=np.array(values)))
            scalar.extend(dict(common,feature_id=name,value=value) for name,value in zip(('a','b'),values))
    frame=pd.DataFrame(vector);frame.attrs['model_feature_value_names']=['a','b']
    return pd.DataFrame(scalar),frame


def test_scalar_and_named_vector_feature_values_match():
    scalar,vector=fixture();left,names=assemble_daily_feature_context(scalar);right,actual=assemble_daily_feature_context(vector)
    assert actual==names
    pd.testing.assert_frame_equal(left[['entity_id','observation_session',*names]],right[['entity_id','observation_session',*names]])
    assert (right.feature_count==2).all()


def test_streamed_slot_take_preserves_values_across_batches(tmp_path):
    from research_pipeline.runtime.model_feature_stream import compact_feature_context

    _, vector = fixture()
    extra = []
    for index in range(258):
        part = vector.iloc[:3].copy()
        part["entity_id"] = f"asset-{index:03d}"
        extra.append(part)
    source = pd.concat(extra, ignore_index=True)
    source.attrs["model_feature_value_names"] = ["a", "b"]

    def scan(consume):
        for start in range(0, len(source), 117):
            consume(source.iloc[start:start + 117].copy())

    actual, names = compact_feature_context(
        scan, PandasFrameBudget(128 * 1024**2), scratch_root=tmp_path,
        value_names=["a", "b"],
    )
    expected, expected_names = assemble_daily_feature_context(source)
    keys = ["entity_id", "observation_session"]
    pd.testing.assert_frame_equal(
        actual.sort_values(keys).reset_index(drop=True),
        expected.sort_values(keys).reset_index(drop=True), check_exact=True,
    )
    assert names == expected_names


def test_vector_footer_names_required_and_streamed(tmp_path):
    _,vector=fixture();vector.attrs={}
    runtime._write_artifact(tmp_path,{'features':vector},status='ok',extra={'semantics_hash':'source'})
    with pytest.raises(ModelMainlineError,match='metadata'):
        runtime._load_bounded_feature_context(tmp_path,PandasFrameBudget(128*1024**2))
    path=tmp_path/'features/part-00000.parquet';table=pq.read_table(path);i=table.schema.get_field_index('value')
    field=table.schema.field(i).with_metadata({b'model_feature_value_names':json.dumps(['a','b']).encode()})
    table=table.cast(table.schema.set(i,field));pq.write_table(table,path)
    with pytest.raises(ModelMainlineError, match="漂移"):
        runtime._load_bounded_feature_context(tmp_path, PandasFrameBudget(128*1024**2))
    _seal_fixture(path)
    (wide,names),_=runtime._load_bounded_feature_context(tmp_path,PandasFrameBudget(128*1024**2))
    assert len(wide)==6 and names==('a__w61','b__w61')
    assert wide.b__w61.isna().sum()==3


def test_vector_rejects_wrong_length_and_duplicate_key():
    _,vector=fixture();vector.at[0,'value']=np.array([1.])
    with pytest.raises(ModelMainlineError,match='长度'):assemble_daily_feature_context(vector)
    _,vector=fixture();duplicate=pd.concat([vector,vector.iloc[:1]],ignore_index=True);duplicate.attrs=vector.attrs
    with pytest.raises(ModelMainlineError,match='不唯一'):assemble_daily_feature_context(duplicate)


def test_causal_commit_preserves_vector_names_and_core_time_facts(tmp_path):
    from datetime import datetime, timezone
    import pyarrow as pa
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore
    store=ExternalArtifactStore(tmp_path)
    staging=store.prepare()
    schema=pa.schema([pa.field('date',pa.string()),pa.field('code',pa.string()),
        pa.field('value',pa.list_(pa.float64()),metadata={b'model_feature_value_names':b'["a","b"]'})])
    table=pa.Table.from_pylist([{'date':'2024-01-02','code':'000001.XSHE','value':[1.,None]},
        {'date':'2024-01-03','code':'000001.XSHE','value':[2.,3.]}],schema=schema)
    pq.write_table(table,staging/'values.parquet')
    facts=pd.DataFrame({
        'date':['2024-01-02','2024-01-03'],
        'code':['000001.XSHE','000001.XSHE'],
        'decision_time':[datetime(2024,1,2,16,tzinfo=timezone.utc),datetime(2024,1,3,16,tzinfo=timezone.utc)],
        'max_source_observation_time':[datetime(2024,1,2,15,tzinfo=timezone.utc),datetime(2024,1,3,15,tzinfo=timezone.utc)],
        'max_source_available_time':[datetime(2024,1,2,15,tzinfo=timezone.utc),datetime(2024,1,3,15,tzinfo=timezone.utc)],
        'source_partition_ids':[['2024-01-02'],['2024-01-03']],
    })
    commit=store.commit(staging,artifact_name='features',artifact_type='research.feature-set.v1',
        producer_scope='project',core_time_facts=pa.Table.from_pandas(facts, preserve_index=False),
        causal_time_key_columns=('date','code'))
    store.verify(commit.semantic_hash)
    result=pq.read_table(store.objects_root/commit.semantic_hash/'values.parquet')
    assert result.schema.field('value').metadata==schema.field('value').metadata
    assert result['value'].to_pylist()==[[1.,None],[2.,3.]]
    assert set(facts.columns)<=set(result.column_names)


def test_status_missing_is_not_equivalent_to_ok_nan():
    scalar,vector=fixture()
    key=scalar.entity_id.eq('A') & scalar.observation_session.eq(scalar.observation_session.iloc[0])
    scalar.loc[key,'status']='missing'
    vector.loc[vector.entity_id.eq('A') & vector.observation_session.eq(vector.observation_session.iloc[0]),'status']='missing'
    left,_=assemble_daily_feature_context(scalar)
    right,_=assemble_daily_feature_context(vector)
    assert len(left)==len(right)==5
    assert right.b__w61.isna().sum()==3
