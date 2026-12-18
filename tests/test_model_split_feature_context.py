"""序列切分的基础特征复用、时间与来源约束；不访问数据库。"""

from __future__ import annotations

from test_walk_forward_model_mainline import _seal_fixture
import pandas as pd
import pyarrow.parquet as pq
import pytest

from research_pipeline.research.modeling import sequence, walk_forward
from research_pipeline.research.modeling.inputs import assemble_daily_feature_context, ModelMainlineError
from research_pipeline.research.dataframe_budget import PandasFrameBudget, PandasFrameBudgetError
import research_pipeline.runtime.walk_forward_model_execution as runtime
from test_qlib_sequence_runtime import BUDGET, source
from test_qlib_sequence_windows import fixture


def execute(root, parameters, name):
    return runtime.execute_model_split_artifact(
        feature_root=root / "features", label_root=root / "labels",
        output_root=root / name, parameters=parameters,
        fixed_clock="2024-06-01T00:00:00Z", max_memory_bytes=BUDGET,
    )


@pytest.mark.parametrize("scope", ["development", "final"])
@pytest.mark.parametrize("condition", ["complete", "missing", "late"])
def test_split_shared_context_matches_independent_assembly(tmp_path, monkeypatch, scope, condition):
    _, _, parameters = source(tmp_path, missing=condition == "missing", late=condition == "late")
    parameters["evaluation_scope"] = scope
    calls = []

    def build(features):
        calls.append(len(features))
        return assemble_daily_feature_context(features)

    monkeypatch.setattr(runtime, "assemble_daily_feature_context", build)
    actual = execute(tmp_path, parameters, "shared")
    assert len(calls) >= 1
    original_windows = runtime.build_runtime_windows
    original_samples = runtime.assemble_daily_model_samples

    raw = pd.concat([pq.read_table(path).to_pandas() for path in (tmp_path / "features" / "features").glob("*.parquet")], ignore_index=True)
    def independent_windows(*args, **kwargs):
        kwargs.pop("_feature_context", None)
        return original_windows(raw, *args[1:], **kwargs)

    def independent_samples(*args, **kwargs):
        kwargs.pop("_feature_context", None)
        return original_samples(raw, *args[1:], **kwargs)

    monkeypatch.setattr(runtime, "build_runtime_windows", independent_windows)
    monkeypatch.setattr(runtime, "assemble_daily_model_samples", independent_samples)
    expected = execute(tmp_path, parameters, "independent")
    assert actual == expected
    for name in actual["row_counts"]:
        actual_frame = pq.ParquetFile(tmp_path / "shared" / name / "part-00000.parquet").read().to_pandas()
        expected_frame = pq.ParquetFile(tmp_path / "independent" / name / "part-00000.parquet").read().to_pandas()
        pd.testing.assert_frame_equal(actual_frame, expected_frame)


def test_window_cropping_does_not_mutate_full_base_context():
    features, targets, calendar = fixture()
    base = assemble_daily_feature_context(features)
    before = base[0].copy(deep=True)
    labels = targets.drop(columns=["sample_id", "target"]).copy()
    labels["label_start_time"] = labels.decision_time
    labels["label_end_time"] = labels.decision_time + pd.Timedelta(days=1)
    labels["available_time"] = labels.label_end_time
    labels["horizon_sessions"] = 1
    labels["forward_return"] = 0.1
    labels["lineage_hash"] = "label-source"
    windows = sequence.build_sequence_windows(
        features, targets.loc[targets.observation_session.between(calendar[1], calendar[4])],
        calendar_sessions=calendar[1:6], feature_columns=base[1], step_len=3,
        _feature_context=base,
    )
    pd.testing.assert_frame_equal(base[0], before)
    assert windows.context.observation_session.min() == calendar[1]
    assert windows.context.observation_session.max() == calendar[5]
    actual, columns = walk_forward.assemble_daily_model_samples(features, labels, horizon_sessions=1,
                                                               _feature_context=base)
    expected, expected_columns = walk_forward.assemble_daily_model_samples(features, labels, horizon_sessions=1)
    pd.testing.assert_frame_equal(actual, expected)
    assert columns == expected_columns
    assert actual.observation_session.min() == calendar[0]
    assert actual.observation_session.max() == calendar[-1]


@pytest.mark.parametrize("change,reason", [
    ("duplicate_feature", "Feature 列不唯一"),
    ("missing_time", "时间不得缺失"),
    ("early_available", "观察时点尚不可见"),
    ("duplicate_label", "末端身份及证券会话必须唯一"),
    ("early_label_start", "Label 不得从决策之前开始"),
])
def test_shared_context_preserves_feature_and_label_rejections(tmp_path, change, reason):
    features, labels, parameters = source(tmp_path)
    label_index = labels.index[15]
    if change == "duplicate_feature":
        features = pd.concat([features, features.iloc[[0]]], ignore_index=True)
    elif change == "missing_time":
        features.loc[0, "available_time"] = pd.NaT
    elif change == "early_available":
        features.loc[0, "available_time"] -= pd.Timedelta(seconds=1)
    elif change == "duplicate_label":
        labels = pd.concat([labels, labels.iloc[[10]]], ignore_index=True)
    elif change == "early_label_start":
        labels.loc[label_index, "label_start_time"] -= pd.Timedelta(seconds=1)
    for name, frame in (("features", features), ("labels", labels)):
        runtime._write_artifact(tmp_path / name, {name: frame}, status="ok", extra={"semantics_hash": "3" * 64})
        if name == "labels":
            frame.to_parquet(tmp_path / name / name / "part-00000.parquet", index=False, row_group_size=1)
            _seal_fixture(tmp_path / name / name / "part-00000.parquet")
    with pytest.raises(ModelMainlineError, match=reason):
        execute(tmp_path, parameters, "split")


@pytest.mark.parametrize("change,reason", [
    ("nonfinite_label", "target 必须有限"),
    ("late_feature", "存在前视偏差"),
])
def test_prepared_context_preserves_sample_value_and_pit_rejections(tmp_path, change, reason):
    features, labels, _ = source(tmp_path)
    if change == "nonfinite_label":
        labels.loc[labels.index[15], "forward_return"] = float("inf")
    else:
        features.loc[0, "available_time"] += pd.Timedelta(seconds=1)
    prepared = assemble_daily_feature_context(features)
    with pytest.raises(ModelMainlineError, match=reason):
        walk_forward.assemble_daily_model_samples(features, labels, horizon_sessions=1, _feature_context=prepared)


def test_split_rejects_feature_lineage_drift_before_context_build(tmp_path, monkeypatch):
    features, _, parameters = source(tmp_path)
    features.loc[0, "lineage_hash"] = "changed-source"
    features.to_parquet(tmp_path / "features" / "features" / "part-00000.parquet", index=False)
    monkeypatch.setattr(runtime, "assemble_daily_feature_context", lambda *_: pytest.fail("来源漂移不得构建基础表"))
    with pytest.raises(ModelMainlineError, match="发生漂移"):
        execute(tmp_path, parameters, "split")


def test_split_checks_window_budget_before_building_base_context(tmp_path, monkeypatch):
    _, _, parameters = source(tmp_path)
    original = PandasFrameBudget.require_additional

    def require(self, size, *, label):
        if label == "Feature分组透视工作集":
            raise PandasFrameBudgetError(label)
        return original(self, size, label=label)

    monkeypatch.setattr(PandasFrameBudget, "require_additional", require)
    monkeypatch.setattr(runtime, "assemble_daily_feature_context", lambda *_: pytest.fail("预算拒绝后不得构建基础表"))
    with pytest.raises(PandasFrameBudgetError, match="工作集"):
        execute(tmp_path, parameters, "split")
