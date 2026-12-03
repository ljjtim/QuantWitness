"""显式候选开发test保持逐时点选择，并保存每个固定候选。"""
import pandas as pd
from research_pipeline.research.validation import build_walk_forward
import research_pipeline.runtime.walk_forward_model_execution as runtime
from test_qlib_model_integration import synthetic_samples,_parameters,_read,BUDGET


def test_all_fixed_candidates_have_development_test_predictions(tmp_path):
    samples,sessions=synthetic_samples();development=samples.iloc[:590].copy()
    split=build_walk_forward(development.rename(columns={'label_start_time':'label_start','label_end_time':'label_end'}),calendar=sessions[:59],train_sessions=30,validation_sessions=10,test_sessions=8,step_sessions=8)
    runtime._write_artifact(tmp_path/'split',{'samples':development,'split_audit':split.audit},status='model_split_succeeded',extra={'split_manifest':runtime._split_payload(split),'feature_columns':['x1','x2'],'holdout_start':str(sessions[60])+'T00:00:00Z','semantics_hash':'2'*64,'validation_sessions':10,'horizon_sessions':1,'evaluation_scope':'development'})
    p=_parameters();p['emit_all_test']=True
    runtime.execute_model_fit_artifact(split_root=tmp_path/'split',parameters=p,output_root=tmp_path/'fit',root_seed=7,max_memory_bytes=BUDGET)
    runtime.execute_model_predict_artifact(split_root=tmp_path/'split',model_root=tmp_path/'fit',output_root=tmp_path/'predict',max_memory_bytes=BUDGET)
    runtime.execute_model_fold_metrics_artifact(prediction_root=tmp_path/'predict',model_root=tmp_path/'fit',parameters=p,output_root=tmp_path/'metrics',max_memory_bytes=BUDGET)
    runtime.execute_model_selection_artifact(metrics_root=tmp_path/'metrics',split_root=tmp_path/'split',model_root=tmp_path/'fit',parameters=p,output_root=tmp_path/'selection',max_memory_bytes=BUDGET)
    prediction=_read(tmp_path/'selection','test_predictions');metrics=_read(tmp_path/'selection','test_metrics')
    assert (prediction.groupby('fold_id').candidate_id.nunique()==2).all()
    assert len(metrics)==2*len(split.folds)
    assert not prediction.duplicated(['candidate_id','fold_id','sample_id']).any()
