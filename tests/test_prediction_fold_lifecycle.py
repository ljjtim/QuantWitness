"""预测consumer在下一fold前释放年度样本和序列对象。"""
import json
import weakref
from dataclasses import dataclass
from types import SimpleNamespace
import numpy as np
import pandas as pd
from research_pipeline.runtime import walk_forward_model_execution as runtime
from research_pipeline.research.modeling.sequence import SequenceWindows


def test_prediction_three_folds_release_all_annual_inputs(tmp_path,monkeypatch):
    references=[]
    models=pd.DataFrame([{'status':'fitted','fold_id':str(i),'config_path':'config.json','candidate_id':'candidate','model_path':'model.pkl'} for i in range(3)])
    config={'candidate':{'model':{'class':'GRU'},'dataset':{'step_len':2}},'feature_columns':['x']}
    (tmp_path/'config.json').write_text(json.dumps(config))
    metadata={'artifact_hash':'split','sequence':{},'split_artifact_hash':'split','search_manifest':{},'objective':'loss'}
    metadata['sequence']={'step_len':2}
    monkeypatch.setattr(runtime,'_read_artifact_metadata',lambda *a:metadata)
    monkeypatch.setattr(runtime,'_load_table',lambda *a,**k:(models,metadata))
    def frames(*a,**k):
        for i in range(3):
            assert all(ref() is None for _,ref in references), [(name,type(ref()).__name__) for name,ref in references if ref() is not None]
            frame=pd.DataFrame({'fold_id':[str(i)],'sample_id':['s'+str(i)],'target':[1.]})
            references.append(('sample',weakref.ref(frame)))
            yield frame
            del frame
    monkeypatch.setattr(runtime,'_fold_frames',frames)
    class Reader:
        def windows(self,ids):
            parts=[pd.DataFrame({'x':[1.]}) for _ in range(4)]
            result=SequenceWindows(*parts,('x',),(),2)
            references.extend((name,weakref.ref(part)) for name,part in zip(('context','targets','members','exclusions'),parts))
            references.append(('windows',weakref.ref(result)))
            return result
        def release_windows(self,windows):pass
    monkeypatch.setattr(runtime,'_fold_reader',lambda *a:Reader())
    monkeypatch.setattr(runtime,'sequence_for_candidate',lambda windows,*a:windows)
    from research_pipeline.research.modeling import gru
    monkeypatch.setattr(gru,'bind_windows',lambda windows,*a:windows)
    monkeypatch.setattr(runtime,'_release_bound_sequence_context',lambda *a:None)
    monkeypatch.setattr(runtime,'predict_bundle',lambda *a,**k:np.array([2.]))
    monkeypatch.setattr(runtime,'_prediction_frame',lambda frame,*a:pd.DataFrame({'candidate_id':['candidate'],'fold_id':[frame.fold_id.iloc[0]],'fold_role':['validation'],'target':[1.],'prediction':[2.]}))
    monkeypatch.setattr(runtime,'_score_semantics',lambda *a:'score')
    monkeypatch.setattr(runtime,'evaluation_labels',lambda *a:np.array([1.]))
    runtime.execute_model_predict_artifact(split_root=tmp_path,model_root=tmp_path,output_root=tmp_path/'output',max_memory_bytes=1024**2)
    assert all(ref() is None for _,ref in references)
