"""最终评价按市场时区覆盖决策及经济结束日，不提前接触收益。"""
import pandas as pd
import pytest

from research_pipeline.runtime.walk_forward_model_execution import (
    ModelMainlineError, _holdout_end, _holdout_time_index,
)
from test_holdout_series import HoldoutSeries, ValidationError, declaration, make_plan, open_plan


def _midnight(day):
    return pd.Timestamp(day, tz="Asia/Shanghai")


@pytest.mark.parametrize("explicit", [True, False])
@pytest.mark.parametrize("horizon, end", [(1, "2024-02-19"), (5, "2024-02-23"), (20, "2024-03-15")])
def test_single_decision_spans_spring_festival_and_weekends(explicit, horizon, end):
    start = _midnight("2024-02-08")
    sample = dict(entity_id="A", observation_session=start.date(), decision_time=start.tz_convert("UTC"))
    predictions = pd.DataFrame([dict(sample, observation_time=start - pd.Timedelta(days=1))])
    labels = pd.DataFrame([dict(sample, label_end_time=_midnight(end).tz_convert("UTC"),
                                available_time=_midnight(end) + pd.Timedelta(days=3))])
    index = _holdout_time_index(labels, predictions if explicit else None, horizon)
    assert _holdout_end(index, start) == end
    assert index.label_available_time.iloc[0] > index.label_end_time.iloc[0]


def test_unlabelled_prediction_preserves_decision_and_rejects_old_index():
    start = _midnight("2024-02-08")
    predictions = pd.DataFrame([dict(entity_id="A", observation_session=start.date(),
                                     observation_time=start, decision_time=start)])
    labels = predictions.drop(columns="observation_time").assign(
        label_end_time=_midnight("2024-03-15"), available_time=_midnight("2024-03-18"), entity_id="B")
    index = _holdout_time_index(labels, predictions, 20)
    assert len(index) == 1 and index.label_end_time.isna().all()
    assert _holdout_end(index, start) == "2024-02-08"
    with pytest.raises(ModelMainlineError, match="暴露时间"):
        _holdout_end(index[["observation_time"]], start)


@pytest.mark.parametrize("restart", ["2024-02-08", "2024-02-20", "2024-02-23"])
def test_committed_interval_blocks_reusing_decision_or_unfinished_label(tmp_path, restart):
    series = HoldoutSeries(declaration(tmp_path))
    index = pd.DataFrame([dict(decision_time=_midnight("2024-02-08"), label_end_time=_midnight("2024-02-23"))])
    plan, frozen = make_plan(series, end=_holdout_end(index, _midnight("2024-02-01")))
    ledger, opened = open_plan(series, plan, frozen)
    series.finish(ledger, opened_hash=opened["opened_hash"], status="committed", result_hash="result", reason=None)
    with pytest.raises(ValidationError, match="已暴露区间重叠"):
        make_plan(series, variant="b", start=restart, end="2024-03-29")
