"""有界批量采样逐值对照Qlib原生窗口和PyTorch尾批。"""
import numpy as np
import pandas as pd
import pytest

pytest.importorskip("qlib")

from qlib.data.dataset import TSDataSampler
from qlib.model.utils import ConcatDataset
from torch.utils.data import DataLoader
from research_pipeline.research.modeling.gru import (
    _BatchSamples,_DailySamples,_BatchConcat,_identity_batch,_vector_sample_values,
)


def sampler(fill):
    days=pd.bdate_range('2024-01-02',periods=5)
    records=[(day,stock) for day in days for stock in ('A','B') if not (stock=='B' and day in (days[1],days[3]))]
    frame=pd.DataFrame(np.arange(len(records)*3,dtype=float).reshape(-1,3),
        index=pd.MultiIndex.from_tuples(records,names=['datetime','instrument']))
    frame.iloc[2,1]=np.nan
    return TSDataSampler(frame,start=days[0],end=days[-1],step_len=4,fillna_type=fill)


@pytest.mark.parametrize('fill',['none','ffill','ffill+bfill'])
def test_vector_batch_matches_native_missing_cross_stock_singleton_and_order(fill):
    native=sampler(fill)
    for indexes in ([0],[len(native)-1],[3,0,5,3],list(range(len(native)))):
        np.testing.assert_equal(_vector_sample_values(native,indexes),native[indexes])
    samples=_BatchSamples(native)
    for index in range(len(native)):
        np.testing.assert_equal(samples[index],native[index])
    daily=_DailySamples(native)
    np.testing.assert_equal(daily[[0,3,1]],native[daily.order[[0,3,1]]])
    assert daily.get_index().equals(native.get_index().sort_values())


def test_sample_batch_weights_and_tail_match_native():
    native=sampler('ffill+bfill');weight=np.arange(len(native),dtype=float)+1
    original=DataLoader(ConcatDataset(native,weight),batch_size=3,shuffle=False,drop_last=False)
    bulk=DataLoader(_BatchConcat(ConcatDataset(_BatchSamples(native),weight)),
        batch_size=3,shuffle=False,drop_last=False,collate_fn=_identity_batch)
    left=list(original);right=list(bulk)
    assert len(left)==len(right)==3
    for expected,actual in zip(left,right):
        for a,b in zip(expected,actual):np.testing.assert_equal(a.numpy(),b.numpy())
    assert len(right[-1][0])==2


def test_daily_loader_keeps_singleton_stock_axis():
    samples=_DailySamples(sampler('ffill+bfill'))
    singleton=[np.array([0])]
    value=next(iter(DataLoader(samples,sampler=singleton,drop_last=False)))
    assert tuple(value.shape)==(1,1,4,3)
