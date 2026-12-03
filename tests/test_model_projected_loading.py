"""模型投影必须保留完整证据校验、数值与时间门禁。"""
from __future__ import annotations

import json
import sqlite3

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform import canonical_json
from research_pipeline.research.dataframe_budget import PandasFrameBudget, pandas_frame_bytes
from research_pipeline.research.modeling import ModelMainlineError, assemble_daily_model_samples, score_model
from research_pipeline.research.modeling.inputs import qlib_matrix
from research_pipeline.runtime.walk_forward_model_execution import (
    _MODEL_FEATURE_COLUMNS, _load_table, _write_artifact, _write_partitioned_artifact,
)


@pytest.fixture(autouse=True)
def reject_database_access(monkeypatch):
    import duckdb

    def reject(*args, **kwargs):
        raise AssertionError("模型投影测试不得连接数据库")

    monkeypatch.setattr(sqlite3, "connect", reject)
    monkeypatch.setattr(duckdb, "connect", reject)


def _facts():
    features, labels = [], []
    for day, session in enumerate(pd.bdate_range("2024-01-02", periods=40, tz="UTC")):
        for entity in ("a", "b"):
            for feature in ("first", "second"):
                features.append({
                    "entity_id": entity, "observation_session": session,
                    "observation_time": session + pd.Timedelta(hours=15),
                    "available_time": session + pd.Timedelta(hours=16),
                    "window_sessions": 5, "feature_id": feature,
                    "value": np.nan if day == 3 else (day + (entity == "b") + (feature == "second")) / 100,
                    "status": "ok", "lineage_hash": "a" * 64,
                    "source_partition_ids": ["来源分区" + str(index) for index in range(59)],
                    "source_note": "完整来源正文" * 600,
                })
            labels.append({
                "entity_id": entity, "observation_session": session,
                "decision_time": session + pd.Timedelta(hours=17),
                "label_start_time": session + pd.Timedelta(hours=17),
                "label_end_time": session + pd.Timedelta(days=1, hours=15),
                "available_time": session + pd.Timedelta(days=2),
                "horizon_sessions": 1, "forward_return": day / 200 + (entity == "b") / 100,
                "lineage_hash": "b" * 64,
                "source_partition_ids": ["标签来源"],
            })
    return pd.DataFrame(features), pd.DataFrame(labels)


def _write(root, features, partitioned):
    if partitioned:
        return _write_partitioned_artifact(
            root, partitioned_tables={"features": (features.iloc[:80], features.iloc[80:])},
            tables=lambda: {}, status="pass", extra={},
        )
    return _write_artifact(root, tables={"features": features}, status="pass", extra={})


@pytest.mark.parametrize("partitioned", [False, True])
def test_projected_full_matrix_predictions_and_metrics_match(tmp_path, partitioned):
    from research_pipeline.research.modeling.qlib import fit_bundle, predict_bundle
    from test_qlib_model_integration import candidate

    features, labels = _facts()
    _write(tmp_path / "input", features, partitioned)
    full_budget, projected_budget = PandasFrameBudget(64 * 1024**2), PandasFrameBudget(64 * 1024**2)
    full, metadata = _load_table(tmp_path / "input", "features", frame_budget=full_budget)
    projected, projected_metadata = _load_table(
        tmp_path / "input", "features", frame_budget=projected_budget, columns=_MODEL_FEATURE_COLUMNS,
    )
    pd.testing.assert_frame_equal(full.loc[:, list(_MODEL_FEATURE_COLUMNS)], projected)
    assert metadata == projected_metadata
    assert projected_budget.retained_bytes == pandas_frame_bytes(projected)
    assert projected_budget.peak_required_bytes <= full_budget.peak_required_bytes
    assert projected_budget.retained_bytes < full_budget.retained_bytes
    original_samples, columns = assemble_daily_model_samples(full, labels, horizon_sessions=1)
    samples, projected_columns = assemble_daily_model_samples(projected, labels, horizon_sessions=1)
    assert columns == projected_columns
    pd.testing.assert_frame_equal(original_samples, samples)
    pd.testing.assert_frame_equal(qlib_matrix(original_samples, columns, label=True), qlib_matrix(samples, columns, label=True))
    predictions = []
    for name, frame in (("full", original_samples), ("projected", samples)):
        row = fit_bundle(
            frame.iloc[:36], frame.iloc[40:56], candidate=candidate(), feature_columns=columns,
            output_root=tmp_path / name, bundle_path="bundles/0/0", root_seed=7,
            fit_scope_ref="same-training-samples",
        )
        predictions.append(predict_bundle(tmp_path / name, row, frame.iloc[60:]))
    np.testing.assert_array_equal(*predictions)
    actual = samples.iloc[60:]["target"].to_numpy()
    assert score_model(actual, predictions[0], objective="neg_mean_squared_error", target_kind="regression") == score_model(
        actual, predictions[1], objective="neg_mean_squared_error", target_kind="regression",
    )


@pytest.mark.parametrize("partitioned", [False, True])
def test_unused_source_tampering_is_rejected_before_projection(tmp_path, partitioned):
    features, _ = _facts()
    _write(tmp_path, features, partitioned)
    path = sorted((tmp_path / "features").glob("*.parquet"))[0]
    attacked = pq.ParquetFile(path).read().to_pandas()
    attacked.at[0, "source_note"] = "篡改未用于模型的来源字段"
    attacked.to_parquet(path, index=False)
    with pytest.raises(ModelMainlineError, match="发生漂移"):
        _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(64 * 1024**2), columns=_MODEL_FEATURE_COLUMNS)


def test_future_availability_still_rejected_after_full_integrity_validation(tmp_path):
    features, labels = _facts()
    features.loc[0, "available_time"] += pd.Timedelta(days=3)
    _write(tmp_path, features, True)
    projected, _ = _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(64 * 1024**2), columns=_MODEL_FEATURE_COLUMNS)
    with pytest.raises(ModelMainlineError, match="晚于决策时点"):
        assemble_daily_model_samples(projected, labels, horizon_sessions=1)


def test_duplicate_feature_keys_still_rejected(tmp_path):
    features, labels = _facts()
    features = pd.concat([features, features.iloc[[0]]], ignore_index=True)
    _write(tmp_path, features, True)
    projected, _ = _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(64 * 1024**2), columns=_MODEL_FEATURE_COLUMNS)
    with pytest.raises(ModelMainlineError, match="Feature 列不唯一"):
        assemble_daily_model_samples(projected, labels, horizon_sessions=1)


def test_partition_descriptor_row_count_is_checked(tmp_path):
    features, _ = _facts()
    metadata = _write(tmp_path, features, True)
    metadata["table_partitions"]["features"][0]["row_count"] += 1
    (tmp_path / "artifact-metadata.json").write_text(canonical_json(metadata), encoding="utf-8")
    with pytest.raises(ModelMainlineError, match="行数发生漂移"):
        _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(64 * 1024**2), columns=_MODEL_FEATURE_COLUMNS)


@pytest.mark.parametrize("partitioned", [False, True])
def test_batch_boundaries_keep_the_complete_record_hash(tmp_path, partitioned):
    features, _ = _facts()
    features = pd.concat([features] * 60, ignore_index=True)
    features["source_note"] = "来源"
    features["source_partition_ids"] = [[] for _ in range(len(features))]
    _write(tmp_path, features, partitioned)
    full, _ = _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(64 * 1024**2))
    projected, _ = _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(64 * 1024**2), columns=_MODEL_FEATURE_COLUMNS)
    pd.testing.assert_frame_equal(full.loc[:, list(_MODEL_FEATURE_COLUMNS)], projected)


def test_partition_projection_runs_with_budget_that_rejects_full_table(tmp_path):
    features, _ = _facts()
    _write_partitioned_artifact(
        tmp_path, partitioned_tables={"features": (features for _ in range(8))},
        tables=lambda: {}, status="pass", extra={},
    )
    with pytest.raises(ModelMainlineError, match="内存预算"):
        _load_table(tmp_path, "features", frame_budget=PandasFrameBudget(8 * 1024**2))
    budget = PandasFrameBudget(8 * 1024**2)
    projected, _ = _load_table(tmp_path, "features", frame_budget=budget, columns=_MODEL_FEATURE_COLUMNS)
    assert len(projected) == 8 * len(features)
    assert budget.retained_bytes == pandas_frame_bytes(projected)


def test_unused_label_source_tampering_is_rejected(tmp_path):
    _, labels = _facts()
    _write_artifact(tmp_path, tables={"labels": labels}, status="pass", extra={})
    path = tmp_path / "labels" / "part-00000.parquet"
    attacked = pq.ParquetFile(path).read().to_pandas()
    attacked.at[0, "source_partition_ids"] = ["篡改来源"]
    attacked.to_parquet(path, index=False)
    columns = tuple(column for column in labels if column != "source_partition_ids")
    with pytest.raises(ModelMainlineError, match="发生漂移"):
        _load_table(tmp_path, "labels", frame_budget=PandasFrameBudget(64 * 1024**2), columns=columns)
