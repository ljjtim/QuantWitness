"""绑定窗口保持原事实校验与输出，不复制已完整消费的成员。"""
import ast,pathlib
from dataclasses import replace
import numpy as np
import pandas as pd
import pytest
import research_pipeline.research.modeling.gru as gru
from test_qlib_sequence_windows import plan


def frame_for(windows):
    ids=windows.targets.loc[~windows.targets.sample_id.isin(windows.exclusions.sample_id)]
    return ids.merge(windows.context.drop(columns=['decision_time'],errors='ignore'),on=['entity_id','observation_session'],validate='one_to_one')


def test_bound_members_share_complete_table_and_keep_original_order():
    windows=plan();frame=frame_for(windows)
    actual=gru.bind_windows(windows,frame,windows.feature_columns,windows.step_len)
    assert np.shares_memory(actual.members.step.to_numpy(),windows.members.step.to_numpy())
    assert actual.members.index.equals(pd.RangeIndex(len(actual.members)))
    assert actual.targets.sample_id.tolist()==frame.sample_id.tolist()
    assert actual.exclusions.empty


@pytest.mark.parametrize('subset',[False,True])
def test_bound_matches_original_algorithm(subset):
    windows=plan();frame=frame_for(windows)
    if subset:frame=frame.iloc[[4,1,7]]
    # 冻结的原算法只在本测试表达复制策略，其他事实校验仍由生产入口执行。
    actual=gru.bind_windows(windows,frame,windows.feature_columns,windows.step_len)
    members=windows.members.loc[windows.members.sample_id.isin(frame.sample_id)].copy().reset_index(drop=True)
    used=windows.context.loc[windows.context.context_index.isin(members.context_index)].copy()
    used=used.sort_values(['observation_session','entity_id']).reset_index(drop=True)
    pd.testing.assert_frame_equal(actual.members,members,check_exact=True)
    pd.testing.assert_frame_equal(actual.context,used,check_exact=True)
