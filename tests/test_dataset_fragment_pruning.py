"""归档扫描按真实footer裁剪，保留顺序和缺统计行组。"""
from datetime import date
from types import SimpleNamespace
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from research_pipeline.data_plane.dataset_files import VerifiedDataset, DatasetFilter
from research_pipeline.data_plane import RunScopedArtifactVerification, activate_artifact_verification, SnapshotIntegrityError

@pytest.mark.parametrize('statistics',[True,False])
def test_fragment_index_preserves_order_and_filters_unprojected_date(tmp_path,statistics):
    files=[]
    for name,days in [('arbitrary',[1,8,2,9]),('other',[15,16])]:
        path=tmp_path/(name+'.parquet');pq.write_table(pa.table({'date':[date(2024,1,d) for d in days],'value':days}),path,row_group_size=1,write_statistics=statistics);files.append(path)
    dataset=object.__new__(VerifiedDataset)
    dataset.schema=pq.read_schema(files[0]);dataset.max_batch_bytes=1024**2
    dataset._reference=SimpleNamespace(manifest_hash='frozen')
    dataset._require_current_binding=lambda:tuple(files)
    filters=(DatasetFilter('date','ge',date(2024,1,2)),DatasetFilter('date','le',date(2024,1,8)))
    session=RunScopedArtifactVerification('fixture')
    with activate_artifact_verification(session):
        fragments=dataset._ordered_fragments(tuple(files))
        expression=__import__('research_pipeline.data_plane.dataset_files',fromlist=['_filter_expression'])._filter_expression(filters,allowed_columns=('date','value'),schema=dataset.schema)
        assert sum(len(f.split_by_row_group(filter=expression,schema=dataset.schema)) for f in fragments)==(2 if statistics else 6)
        for _ in range(2):
            batches=list(dataset._iter_ordered_file_batches(columns=('value',),filters=filters,allowed_columns=('date','value'),batch_size=1))
            assert [x for b in batches for x in b.column(0).to_pylist()]==[8,2]
        assert session.count('parquet_fragment_index')==1
        files[0].write_bytes(files[0].read_bytes()+b'changed')
        with pytest.raises(SnapshotIntegrityError,match='发生变化'):dataset._ordered_fragments(tuple(files))
