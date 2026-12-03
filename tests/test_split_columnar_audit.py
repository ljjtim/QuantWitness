"""列式审计保持公共三入口的逐行合同。"""
import pandas as pd
import pytest
from research_pipeline.research.validation import splits
from test_research_purged_splits import _samples, _calendar

@pytest.mark.parametrize('method',['purged','rolling','explicit'])
def test_columnar_audit_matches_original_rows(method):
    samples=_samples();calendar=_calendar()
    if method=='purged':actual=splits.build_purged_kfold(samples,calendar=calendar,folds=4,embargo_sessions=1)
    elif method=='rolling':actual=splits.build_walk_forward(samples,calendar=calendar,train_sessions=6,validation_sessions=3,test_sessions=2,step_sessions=3,embargo_sessions=1,expanding=False)
    else:actual=splits.build_explicit_walk_forward(samples,calendar=calendar,folds=[{'fold_id':'one','train':[calendar[0],calendar[7]],'validation':[calendar[8],calendar[13]],'test':[calendar[14],calendar[20]]}])
    frame=splits._normalize_samples(samples);rows=[]
    for fold in actual.folds:
        roles={}
        for role,ids in [('train',fold.train_ids),('validation',fold.validation_ids),('test',fold.test_ids),('purged',fold.purged_ids),('embargoed',fold.embargoed_ids)]:roles.update(dict.fromkeys(ids,role))
        for row in frame.itertuples(index=False):
            if row.sample_id in roles:rows.append(dict(fold_id=fold.fold_id,sample_id=row.sample_id,role=roles[row.sample_id],observation_time=row.observation_time.isoformat(),label_start=row.label_start.isoformat(),label_end=row.label_end.isoformat(),exclusion_reason=roles[row.sample_id] if roles[row.sample_id] in {'purged','embargoed'} else None))
    expected=pd.DataFrame(rows).sort_values(['fold_id','sample_id'],kind='mergesort').reset_index(drop=True)
    pd.testing.assert_frame_equal(actual.audit,expected,check_exact=True)

def test_audit_budget_checks_before_large_allocation():
    from research_pipeline.research.dataframe_budget import PandasFrameBudget, PandasFrameBudgetError
    with pytest.raises(PandasFrameBudgetError):
        splits.build_purged_kfold(_samples(),calendar=_calendar(),folds=4,
                                  frame_budget=PandasFrameBudget(100))
    budget=PandasFrameBudget(1024**2)
    result=splits.build_purged_kfold(_samples(),calendar=_calendar(),folds=4,frame_budget=budget)
    assert budget.retained_bytes>0
    assert len(result.audit)==96
