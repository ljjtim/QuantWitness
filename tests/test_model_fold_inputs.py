"""折窗口粗筛与样本精筛必须逐行等价。"""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.research.dataframe_budget import PandasFrameBudget
from research_pipeline.runtime.model_fold_inputs import FoldInputReader, _date_groups


@pytest.mark.parametrize("mode", ["sorted", "mixed", "missing", "null"])
def test_fold_groups_preserve_order_and_sample_ids(tmp_path, mode):
    dates = pd.date_range("2024-01-01", periods=120, tz="Asia/Shanghai")
    if mode == "mixed":
        dates = dates.take([i for k in range(60) for i in (k, 119-k)])
    data = pd.DataFrame(dict(observation_time=dates, observation_date=dates.date,
                             sample_id=range(120), target=range(120)))
    if mode == "null":
        data.loc[0, ["observation_time", "observation_date"]] = None
    path = tmp_path / "samples"
    pq.write_table(pa.Table.from_pandas(data, preserve_index=False), path,
                   row_group_size=10, write_statistics=mode != "missing")
    reader = FoldInputReader(tmp_path, {"row_counts": {"prediction_samples": 120}},
                             PandasFrameBudget(2**25), lambda *_: [path], lambda *_: None)
    with pq.ParquetFile(path) as file:
        assert _date_groups(file, "other", ("2024-01-01", "2024-01-02")) is None
        for start in (12, 43, 76):
            span = (dates.sort_values()[start].date(), dates.sort_values()[start+4].date())
            groups = _date_groups(file, "observation_date", span)
            if mode == "sorted":
                assert len(groups) <= 2
            elif mode in ("missing", "null"):
                assert groups is None
            ids = data.loc[data.observation_date.between(*span), "sample_id"].tolist()[::2]
            for prediction in (False, True):
                full = reader.samples(ids, prediction=prediction)
                selected = reader.samples(ids, prediction=prediction, date_range=span)
                pd.testing.assert_frame_equal(full, selected, check_exact=True)
                assert selected.sample_id.tolist() == ids
