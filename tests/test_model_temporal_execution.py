"""模型时点隔离、分区读取和 canonical 编码合同。"""
from __future__ import annotations

from datetime import date, datetime, timezone
import tracemalloc

import numpy as np
from test_walk_forward_model_mainline import _seal_fixture
import pandas as pd
import pytest

from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.platform.canonical import typed_canonical_hash_streamed
from research_pipeline.research.validation import build_walk_forward
import research_pipeline.research.validation.holdout_series as holdout_series
from research_pipeline.research.dataframe_budget import PandasFrameBudget
import research_pipeline.research.modeling.walk_forward as modeling
import research_pipeline.runtime.walk_forward_model_execution as runtime
from test_qlib_model_integration import candidate as qlib_candidate, research_series, _parameters


BUDGET = 128 * 1024**2


def _old_records(frame):
    clean = frame.astype(object).where(pd.notna(frame), None)
    records = clean.to_dict("records")
    for row in records:
        for key, value in tuple(row.items()):
            if isinstance(value, pd.Timestamp) or hasattr(value, "isoformat"):
                row[key] = value.isoformat()
            elif isinstance(value, np.ndarray):
                row[key] = value.tolist()
            elif isinstance(value, np.generic):
                row[key] = value.item()
    return records


def test_streamed_model_records_preserve_original_typed_encoding():
    frame = pd.DataFrame({
        "文本": ["中文", "", None],
        "整数": pd.Series([1, None, -3], dtype="Int64"),
        "浮点": [np.float32(0.1), -0.0, np.nan],
        "真假": pd.Series([True, False, None], dtype="boolean"),
        "时间": [pd.Timestamp("2024-01-02T15:00:00+08:00"), pd.NaT, pd.Timestamp("2024-01-04T00:00:00Z")],
        "日期": [date(2024, 1, 2), None, date(2024, 1, 4)],
        "数组": [np.array([1, 2]), np.array([], dtype=int), np.array([3])],
        "列表": [[1, "a", None], [], [True]],
        "对象": [{"z": 1.0, "a": False}, {}, {"中文": [1, 2]}],
    })
    for view in (frame, frame.iloc[::-1], frame.iloc[:0], frame.loc[:, list(reversed(frame.columns))]):
        assert typed_canonical_hash_streamed(runtime._records(view)) == typed_canonical_hash(_old_records(view))


def test_streamed_model_hash_does_not_build_a_whole_typed_tree():
    frame = pd.DataFrame({"id": np.arange(8000), "value": np.arange(8000) / 10, "text": "样本"})

    def measure(operation):
        tracemalloc.start()
        try:
            digest = operation()
            return digest, tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    old, old_peak = measure(lambda: typed_canonical_hash(_old_records(frame)))
    streamed, streamed_peak = measure(lambda: typed_canonical_hash_streamed(runtime._records(frame)))
    assert streamed == old
    assert streamed_peak < old_peak / 4


def _samples(size=18):
    sessions = pd.date_range("2024-01-01", periods=size, tz="UTC")
    decision = sessions + pd.Timedelta(hours=15)
    end = sessions + pd.Timedelta(days=1, hours=14)
    return pd.DataFrame({
        "sample_id": [f"s{i:02}" for i in range(size)],
        "observation_time": decision,
        "decision_time": decision,
        "label_start_time": decision,
        "label_end_time": end,
        "label_available_time": end,
        "target": np.zeros(size),
        "x": np.arange(size, dtype=float),
    }), sessions


def _split(samples, sessions):
    return build_walk_forward(
        samples.rename(columns={"label_start_time": "label_start", "label_end_time": "label_end"}),
        calendar=sessions, train_sessions=3, validation_sessions=3, test_sessions=2,
        step_sessions=1, embargo_sessions=0, expanding=True,
    )


def test_walk_forward_filters_label_availability_at_each_fit_and_selection():
    frame, sessions = _samples()
    # 1月2日结束，但1月8日才可见，1月4日及1月6日拟合均不得训练。
    frame.loc[0, "label_available_time"] = pd.Timestamp("2024-01-08T14:00:00Z")
    # 1月5日结束的验证标签在首个测试段之后才可见。
    frame.loc[3, "label_available_time"] = pd.Timestamp("2024-01-09T14:00:00Z")
    split = _split(frame, sessions)
    assert "s00" not in split.folds[0].train_ids
    assert "s00" not in split.folds[2].train_ids
    assert "s00" in split.folds[4].train_ids
    assert "s03" not in split.folds[0].validation_ids
    assert {"s00", "s03"} <= set(split.folds[0].purged_ids)
    index = frame.set_index("sample_id")
    for fold in split.folds:
        fit_time = index.loc[list(fold.validation_ids), "decision_time"].min()
        selection_time = index.loc[list(fold.test_ids), "decision_time"].min()
        assert (index.loc[list(fold.train_ids), "label_available_time"] <= fit_time).all()
        assert (index.loc[list(fold.validation_ids), "label_available_time"] <= selection_time).all()




def _read(root, table):
    return pd.concat([pd.read_parquet(path) for path in sorted((root / table).glob("*.parquet"))], ignore_index=True)






def test_partition_role_filter_checks_selected_content_before_yield(tmp_path):
    frames = [pd.DataFrame({"fold_id": ["f1"], "fold_role": [role], "x": [1.0]}) for role in ("train", "validation", "test")]
    metadata = runtime._write_partitioned_artifact(tmp_path, partitioned_tables={"transformed_samples": frames},
        tables=lambda: {}, status="ok", extra={})
    assert metadata["table_hashes"]["transformed_samples"] == typed_canonical_hash(metadata["table_partitions"]["transformed_samples"])
    frames[0].assign(x=2.0).to_parquet(tmp_path / "transformed_samples" / "part-00000.parquet", index=False)
    with pytest.raises(runtime.ModelMainlineError, match="漂移"):
        list(runtime._iter_table_frames(tmp_path, "transformed_samples", frame_budget=PandasFrameBudget(BUDGET), fold_role="train"))


@pytest.mark.parametrize("objective,target_kind", [("neg_mean_squared_error", "regression"), ("neg_mean_absolute_error", "regression")])
def test_locked_holdout_freezes_greater_direction(tmp_path, monkeypatch, objective, target_kind):
    frame, _ = _samples()
    captured = {}

    class Frozen(Exception):
        pass

    def capture(**kwargs):
        captured.update(kwargs["freeze_payload"])
        raise Frozen

    monkeypatch.setattr(holdout_series.HoldoutAccessPlan, "build", capture)
    with pytest.raises(Frozen):
        modeling.evaluate_locked_holdout(
            frame.iloc[:8], development_ids=tuple(frame.iloc[:8]["sample_id"]), holdout_ids=("s10",),
            holdout_start="2024-01-11", holdout_end="2024-01-11", feature_columns=("x",),
            selected_candidate=qlib_candidate(), target_kind=target_kind, objective=objective,
            validation_sessions=2, output_root=tmp_path/"model", research_identity_hash="1" * 64,
            data_snapshot_hash="2" * 64, selection_hash="3" * 64, package_hash="4" * 64,
            implementation_hash="5" * 64, actor="test", reason="test",
            unlock_at=datetime(2024, 1, 1, tzinfo=timezone.utc), fixed_clock=datetime(2024, 2, 1, tzinfo=timezone.utc),
            ledger_root=tmp_path/"test-model"/"ledgers", research_series=research_series(tmp_path), root_seed=17, holdout_preflight=lambda: {}, holdout_loader=lambda: frame.iloc[10:11],
        )
    assert captured["direction"] == "greater"
    actual = np.array([0.0, 1.0])
    assert modeling.score_model(actual, actual, objective=objective, target_kind=target_kind) > modeling.score_model(actual, 1 - actual, objective=objective, target_kind=target_kind)




@pytest.mark.parametrize("label_timezone", ["UTC", "+08:00"])
def test_split_runtime_preserves_label_availability_and_holdout_fit_boundary(tmp_path, label_timezone):
    samples, sessions = _samples()
    features = pd.DataFrame({
        "entity_id": "A", "observation_session": sessions.date,
        "observation_time": samples["observation_time"], "available_time": samples["decision_time"],
        "window_sessions": 1, "feature_id": "trend", "value": samples["x"],
        "status": "ok", "lineage_hash": "1" * 64,
    })
    labels = pd.DataFrame({
        "entity_id": "A", "observation_session": sessions.date,
        "decision_time": samples["decision_time"], "label_start_time": samples["label_start_time"],
        "label_end_time": samples["label_end_time"], "available_time": samples["label_available_time"],
        "horizon_sessions": 1, "forward_return": samples["target"], "lineage_hash": "2" * 64,
    })
    labels.loc[0, "available_time"] = pd.Timestamp("2024-01-08T14:00:00Z")
    labels.loc[1, "available_time"] = pd.Timestamp("2024-02-01T00:00:00Z")
    for column in ("decision_time", "label_start_time", "label_end_time", "available_time"):
        labels[column] = pd.to_datetime(labels[column], utc=True).dt.tz_convert(label_timezone)
    for name, frame in (("features", features), ("labels", labels)):
        runtime._write_artifact(tmp_path / name, {name: frame}, status="ok", extra={"semantics_hash": "3" * 64})
        if name == "labels":
            frame.to_parquet(tmp_path / name / name / "part-00000.parquet", index=False, row_group_size=1)
            _seal_fixture(tmp_path / name / name / "part-00000.parquet")
    result = runtime.execute_model_split_artifact(
        feature_root=tmp_path / "features", label_root=tmp_path / "labels", output_root=tmp_path / "split",
        parameters={"holdout_start": "2024-01-16T00:00:00Z", "horizon_sessions": 1,
            "target_field": "forward_return", "calendar_sessions": list(sessions.date),
            "train_sessions": 3, "validation_sessions": 3, "test_sessions": 2, "step_sessions": 1,
            "embargo_sessions": 0, "expanding": True},
        fixed_clock="2024-03-01T00:00:00Z", max_memory_bytes=BUDGET,
    )
    first = result["split_manifest"]["folds"][0]
    assert "A:2024-01-01:h1" not in first["train_ids"]
    development = _read(tmp_path / "split", "samples")
    assert "A:2024-01-02:h1" not in set(development["sample_id"])
    assert "label_available_time" in development

@pytest.mark.parametrize("available_hour,allowed", [(15, True), (17, False)])
def test_locked_holdout_fit_uses_exact_zoned_start(tmp_path, monkeypatch, available_hour, allowed):
    samples, _ = _samples()
    development = samples.iloc[:8].copy()
    development.loc[7, "label_available_time"] = pd.Timestamp(f"2024-01-10T{available_hour}:00:00Z")

    class FitReached(Exception):
        pass

    def reached(*args, **kwargs):
        raise FitReached

    monkeypatch.setattr(modeling, "model_dependency_preflight", reached)
    expected = FitReached if allowed else modeling.ModelMainlineError
    with pytest.raises(expected):
        modeling.evaluate_locked_holdout(
            development, development_ids=tuple(development["sample_id"]), holdout_ids=("s10",),
            holdout_start="2024-01-11T00:00:00+08:00", holdout_end="2024-01-11", feature_columns=("x",),
            selected_candidate=qlib_candidate(), target_kind="regression", objective="neg_mean_squared_error",
            validation_sessions=2, output_root=tmp_path/"model", research_identity_hash="1" * 64,
            data_snapshot_hash="2" * 64, selection_hash="3" * 64, package_hash="4" * 64,
            implementation_hash="5" * 64, actor="test", reason="test",
            unlock_at=datetime(2024, 1, 1, tzinfo=timezone.utc), fixed_clock=datetime(2024, 2, 1, tzinfo=timezone.utc),
            ledger_root=tmp_path/"test-model"/"ledgers", research_series=research_series(tmp_path), root_seed=17, holdout_preflight=lambda: {}, holdout_loader=lambda: samples.iloc[10:11],
        )
    assert not list(tmp_path.rglob("opened.json"))


@pytest.mark.parametrize("version", ["research-qlib-model-v1", "research-walk-forward-model-v3", "research-walk-forward-model-v2", None])
def test_public_model_fit_rejects_old_or_missing_contract_before_reading_pages(tmp_path, monkeypatch, version):
    import json

    runtime._write_artifact(tmp_path / "preprocess", {"samples": pd.DataFrame({"fold_id": ["f1"]})},
                            status="model_preprocess_succeeded", extra={})
    path = tmp_path / "preprocess" / "artifact-metadata.json"
    metadata = json.loads(path.read_text(encoding="utf-8"))
    metadata["contract_version"] = version
    path.write_text(canonical_json(metadata), encoding="utf-8")

    def forbidden(*args, **kwargs):
        pytest.fail("版本拒绝前不得读取模型数据页或进行依赖预检")

    monkeypatch.setattr(runtime.pq, "ParquetFile", forbidden)
    monkeypatch.setattr(runtime, "model_dependency_preflight", forbidden)
    with pytest.raises(runtime.ModelMainlineError, match="合同版本"):
        runtime.execute_model_fit_artifact(split_root=tmp_path / "preprocess", parameters=_parameters(),
            output_root=tmp_path / "fit", root_seed=17, max_memory_bytes=BUDGET)
    assert not (tmp_path / "fit").exists()


def test_model_partition_contract_requires_descriptors(tmp_path):
    import json

    runtime._write_partitioned_artifact(tmp_path, partitioned_tables={"transformed_samples": [
        pd.DataFrame({"fold_id": ["f1"], "fold_role": ["train"], "x": [1.0]})]},
        tables=lambda: {}, status="ok", extra={})
    path = tmp_path / "artifact-metadata.json"
    metadata = json.loads(path.read_text(encoding="utf-8"))
    metadata.pop("table_partitions")
    metadata.pop("artifact_hash")
    metadata["artifact_hash"] = typed_canonical_hash(metadata)
    path.write_text(canonical_json(metadata), encoding="utf-8")
    with pytest.raises(runtime.ModelMainlineError, match="分区描述"):
        list(runtime._iter_table_frames(tmp_path, "transformed_samples",
            frame_budget=PandasFrameBudget(BUDGET), fold_role="train"))


def test_no_visible_validation_labels_rejects_fold_without_future_fallback():
    from research_pipeline.research.validation import ValidationError

    samples, sessions = _samples()
    samples.loc[3:5, "label_available_time"] = pd.Timestamp("2024-02-01T00:00:00Z")
    with pytest.raises(ValidationError, match="标签 purge 后训练集或验证集为空"):
        _split(samples, sessions)
