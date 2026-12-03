"""同会话序列事实引用绑定输出根与实际fold。"""
import json
from pathlib import Path
from research_pipeline.runtime import walk_forward_model_execution as runtime
from test_model_fit_session import _prepare_split,add_windows,tasks_for


def test_shared_sequence_facts_follow_bound_fold_and_output_root(tmp_path,monkeypatch):
    import research_pipeline.research.modeling.gru as gru
    _prepare_split(tmp_path);metadata=add_windows(tmp_path);seen=[];saved=[]
    monkeypatch.setattr(gru,'bind_windows',lambda windows,*args:windows)
    def fit(**kwargs):
        facts=kwargs['sequence_facts'];seen.append(facts)
        if facts is None:
            facts={'schema':'research.qlib-sequence-input.v2','files':{'context':f"bundles/{kwargs['fold_index']}/{kwargs['candidate_index']}/context.parquet"}}
            saved.append(facts)
        relative=f"candidate-{kwargs['candidate_index']}.json";root=Path(kwargs['output_root']);root.mkdir(exist_ok=True)
        (root/relative).write_text(json.dumps({'sequence':facts}))
        return {'status':'fitted','config_path':relative}
    monkeypatch.setattr(runtime,'_fit_candidate_fold',fit)
    session={};task=tasks_for(tmp_path,metadata,1)[0];task['candidate']={'model':{'class':'GRU'}}
    runtime._execute_spawn_fit({**task,'_worker_session_inputs':session})
    runtime._execute_spawn_fit({**task,'candidate_index':1,'_worker_session_inputs':session})
    runtime._execute_spawn_fit({**task,'fold_index':1,'candidate_index':2,'_worker_session_inputs':session})
    runtime._execute_spawn_fit({**task,'output_root':str(tmp_path/'other'),'candidate_index':3,'_worker_session_inputs':session})
    assert seen[0] is None and seen[1]==saved[0]
    assert seen[2] is None and seen[3] is None
    assert len(saved)==3
