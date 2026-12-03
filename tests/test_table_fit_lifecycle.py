"""表格拟合在模型训练前释放已移交的临时矩阵。"""
import weakref
import pandas as pd
from research_pipeline.research.modeling import qlib
from test_qlib_model_integration import synthetic_samples,candidate


def test_table_temporary_matrices_destroyed_before_model_fit(tmp_path,monkeypatch):
    from qlib.contrib.model.linear import LinearModel
    from qlib.data.dataset.processor import RobustZScoreNorm
    samples,_=synthetic_samples()
    refs=[]
    original_matrix=qlib._matrix
    original_call=RobustZScoreNorm.__call__
    original_dataset=qlib._dataset
    preparing_handler=False
    def dataset(*args,**kwargs):
        nonlocal preparing_handler
        preparing_handler=True
        return original_dataset(*args,**kwargs)
    def matrix(*args,**kwargs):
        result=original_matrix(*args,**kwargs);refs.append(weakref.ref(result));return result
    def process(self,data):
        result=original_call(self,data)
        if not preparing_handler:refs.append(weakref.ref(result))
        return result
    original_fit=LinearModel.fit
    def fit(self,dataset,**kwargs):
        assert all(ref() is None for ref in refs)
        return original_fit(self,dataset,**kwargs)
    monkeypatch.setattr(qlib,'_matrix',matrix)
    monkeypatch.setattr(qlib,'_dataset',dataset)
    monkeypatch.setattr(RobustZScoreNorm,'__call__',process)
    monkeypatch.setattr(LinearModel,'fit',fit)
    qlib.fit_bundle(samples.iloc[:390],samples.iloc[400:490],candidate=candidate(),feature_columns=('x1','x2'),output_root=tmp_path,bundle_path='bundle',root_seed=7,fit_scope_ref='scope')
