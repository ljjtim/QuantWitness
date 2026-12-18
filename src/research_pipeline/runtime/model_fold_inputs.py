"""在原工件身份内按fold读取模型表与实际引用窗口。"""
from datetime import date

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from research_pipeline.research.modeling.sequence import SequenceWindows


def _date_groups(parquet, column, date_range):
    """只排除统计能证明不相交的行组；缺少可信统计时沿用全读。"""
    if not date_range or len(date_range) != 2:
        return None
    try:
        start, end = (pd.Timestamp(day).date() for day in date_range)
        if type(start) is not date or type(end) is not date or start > end:
            return None
        index = parquet.schema_arrow.get_field_index(column)
        if index < 0:
            return None
        field = parquet.schema_arrow.field(index)
        if not (pa.types.is_date(field.type) or pa.types.is_timestamp(field.type)):
            return None
        groups = []
        for i in range(parquet.num_row_groups):
            chunk = parquet.metadata.row_group(i).column(index)
            stats = chunk.statistics
            if chunk.path_in_schema != column or not stats or not stats.has_min_max or stats.null_count != 0:
                return None
            lo, hi = pd.Timestamp(stats.min), pd.Timestamp(stats.max)
            if pd.isna(lo) or pd.isna(hi) or lo > hi:
                return None
            if pa.types.is_timestamp(field.type) and field.type.tz:
                lo, hi = lo.tz_convert(field.type.tz), hi.tz_convert(field.type.tz)
            if lo.date() <= end and hi.date() >= start:
                groups.append(i)
        return groups
    except (ValueError, TypeError, OverflowError, NotImplementedError):
        return None


class FoldInputReader:
    def __init__(self, root, metadata, budget, paths, verify):
        self.root, self.metadata, self.budget = root, metadata, budget
        self.paths, self.verify = paths, verify
        self.verified = set()

    def table(self, name, *, predicate=None, date_range=None, date_column="observation_date"):
        if name not in self.verified:
            self.verify(self.root, name, self.metadata, self.budget)
            self.verified.add(name)
        paths = self.paths(self.root, name)
        def batches():
            schema = None
            emitted = False
            for path in paths:
                parquet = pq.ParquetFile(path)
                try:
                    if schema is None:
                        schema = parquet.schema_arrow
                    # 先解码有界批次再过滤，避免Dataset按整行组筛选时的原生工作区累积。
                    groups = _date_groups(parquet, date_column, date_range)
                    for batch in parquet.iter_batches(batch_size=8192, row_groups=groups, use_threads=False):
                        table = pa.Table.from_batches([batch])
                        selected = table if predicate is None else table.filter(predicate)
                        if len(selected):
                            emitted = True
                            yield from selected.to_batches()
                finally:
                    parquet.close()
            if not emitted and schema is not None:
                yield pa.RecordBatch.from_arrays(
                    [pa.array([], type=field.type) for field in schema], schema=schema)
        return self.budget.collect_arrow_batches(batches(), label='fold/'+name)

    def samples(self, ids, *, prediction=False, date_range=None):
        name = 'prediction_samples' if prediction and 'prediction_samples' in self.metadata.get('row_counts', {}) else 'samples'
        return self.table(name, predicate=ds.field('sample_id').isin(list(ids)), date_range=date_range,
                          date_column="observation_date" if name == "prediction_samples" else "observation_time")

    def windows(self, ids):
        spec = self.metadata.get('sequence')
        if spec is None:
            return None
        targets = self.table('sequence_targets', predicate=ds.field('sample_id').isin(list(ids)))
        members = self.table('sequence_members', predicate=ds.field('sample_id').isin(list(ids)))
        referenced = np.unique(members.context_index.to_numpy())
        context = self.table('sequence_context', predicate=ds.field('context_index').isin(referenced))
        exclusions = self.table('sequence_exclusions', predicate=ds.field('sample_id').isin(list(ids)))
        calendar = tuple(pd.Timestamp(day).date() for day in spec['calendar_sessions'])
        return SequenceWindows(
            context, targets, members, exclusions, tuple(spec['feature_columns']),
            calendar, spec['step_len'],
        )

    def release_windows(self, windows):
        if windows is not None:
            for name in ('context', 'targets', 'members', 'exclusions'):
                self.budget.release_frame(getattr(windows, name))
