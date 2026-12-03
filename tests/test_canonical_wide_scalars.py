"""宽标量批缓冲与原类型字节协议严格一致。"""
from decimal import Decimal
import hashlib
from types import MappingProxyType
import pytest
from research_pipeline.platform import canonical as codec
from research_pipeline.platform.errors import CanonicalEncodingError
from test_canonical_compact_encoding import _streamed_bytes

@pytest.mark.parametrize('count',[65,160,256,257])
@pytest.mark.parametrize('wrapped',[False,True])
def test_wide_scalar_bytes_and_hash(count,wrapped):
    values=[None,True,False,0,2**255,-0.0,0.0,5e-324,1e308,'中文😀"\\\n']
    row={f'key{i:03d}':values[i%len(values)] for i in range(count)}
    value=MappingProxyType(row) if wrapped else row
    expected=codec.typed_canonical_bytes(value)
    assert _streamed_bytes(value)==expected
    assert codec.typed_canonical_hash(value)==hashlib.sha256(expected).hexdigest()
    assert codec.typed_canonical_hash_streamed(iter([value]))==codec.typed_canonical_hash([value])

@pytest.mark.parametrize('value',[float('nan'),float('inf'),-float('inf'),Decimal('1')])
def test_wide_invalid_scalars_are_rejected(value):
    row={str(i):float(i) for i in range(160)};row['bad']=value
    with pytest.raises(CanonicalEncodingError):codec.typed_canonical_hash(row)


def test_wide_character_chunks_are_bounded_and_exact():
    row={str(i)+'\\\n'*100:'😀"\\\n'*60 for i in range(256)}
    parts=list(codec._TypedCanonicalEncoder().parts(row))
    assert len(parts)>1
    assert max(map(len,parts))<=codec._WIDE_SCALAR_BUFFER_MAX_CHARACTERS
    assert _streamed_bytes(row)==codec.typed_canonical_bytes(row)


def test_long_scalar_and_nested_mapping_keep_protocol():
    for item in ['x'*10000,2**1000,{'nested':[1,True,-0.0]}]:
        row={str(i):i for i in range(160)};row['last']=item
        assert _streamed_bytes(row)==codec.typed_canonical_bytes(row)

@pytest.mark.parametrize('change',['order','keys','nested','invalid'])
def test_repeated_wide_layout_keeps_full_validation(change):
    row={f'x{i:03d}':float(i) for i in range(160)}
    rows=[row,dict(row)]
    if change=='order':rows.append(dict(reversed(list(row.items()))))
    elif change=='keys':rows.append({**row,'new':None})
    elif change=='nested':rows.append({**row,'x001':{'date':'2020-01-01'}})
    else:rows.append({**row,'x001':float('nan')})
    if change=='invalid':
        with pytest.raises(CanonicalEncodingError):codec.typed_canonical_hash_streamed(iter(rows))
    else:
        assert _streamed_bytes(rows)==codec.typed_canonical_bytes(rows)
        assert codec.typed_canonical_hash_streamed(iter(rows))==codec.typed_canonical_hash(rows)


def test_records_exact_types_and_fallback_match_original():
    import ast
    from datetime import date
    from pathlib import Path
    import numpy as np
    import pandas as pd
    from research_pipeline.runtime.walk_forward_model_execution import _records
    # 原逐单元规则作为独立参考，覆盖混合对象路径。
    def reference(frame):
        for values in frame.itertuples(index=False,name=None):
            row={}
            for key,value in zip(frame.columns,values):
                if isinstance(value,np.ndarray):value=value.tolist()
                if isinstance(value,(list,tuple)):value=[None if isinstance(x,(float,np.floating)) and np.isnan(x) else x for x in value]
                elif value is None or (not isinstance(value,(list,tuple,dict)) and pd.isna(value)):value=None
                elif isinstance(value,pd.Timestamp) or hasattr(value,'isoformat'):value=value.isoformat()
                elif isinstance(value,np.generic):value=value.item()
                row[key]=value
            yield row
    frame=pd.DataFrame({'x':pd.Series([None,np.nan,-0.0,True,2,'中文',date(2020,1,1),pd.Timestamp('2020-01-02'),np.array([1.,np.nan]),{'a':1}],dtype=object)})
    assert list(_records(frame))==list(reference(frame))

