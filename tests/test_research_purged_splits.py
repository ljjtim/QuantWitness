from __future__ import annotations

import pandas as pd
import pytest

from research_pipeline.research.validation import ValidationError, build_purged_kfold, build_walk_forward


def _calendar() -> list[str]:
    return pd.bdate_range("2024-01-02", periods=24).strftime("%Y-%m-%d").tolist()


def _samples() -> pd.DataFrame:
    sessions = pd.bdate_range("2024-01-02", periods=24)
    return pd.DataFrame(
        {
            "sample_id": [f"s{index:02d}" for index in range(len(sessions))],
            "observation_time": sessions + pd.Timedelta(hours=15),
            "label_start": sessions + pd.Timedelta(days=1, hours=9),
            "label_end": sessions + pd.Timedelta(days=3, hours=15),
        }
    )


def test_purged_kfold_removes_real_interval_overlap_and_embargo() -> None:
    samples = _samples()
    manifest = build_purged_kfold(samples, calendar=_calendar(), folds=4, embargo_sessions=1)
    assert len(manifest.folds) == 4
    assert len(manifest.manifest_hash) == 64
    indexed = samples.set_index("sample_id")
    for fold in manifest.folds:
        eval_frame = indexed.loc[list(fold.validation_ids)]
        train = indexed.loc[list(fold.train_ids)]
        eval_start = eval_frame["observation_time"].min()
        eval_end = eval_frame["observation_time"].max()
        assert not ((train["label_start"] <= eval_end) & (train["label_end"] >= eval_start)).any()
    assert set(manifest.audit["role"]) >= {"train", "validation", "purged"}


def test_walk_forward_uses_only_past_training_labels() -> None:
    samples = _samples()
    manifest = build_walk_forward(samples, calendar=_calendar(), train_sessions=6, validation_sessions=3, test_sessions=2, step_sessions=3, embargo_sessions=1)
    indexed = samples.set_index("sample_id")
    for fold in manifest.folds:
        train = indexed.loc[list(fold.train_ids)]
        validation = indexed.loc[list(fold.validation_ids)]
        test = indexed.loc[list(fold.test_ids)]
        assert train["label_end"].max() < min(validation["observation_time"].min(), test["observation_time"].min())
        assert validation["label_end"].max() < test["observation_time"].min()
        assert set(fold.embargoed_ids).isdisjoint(fold.test_ids)
    assert any(fold.embargoed_ids for fold in manifest.folds)


def test_invalid_calendar_and_short_window_fail_closed() -> None:
    with pytest.raises(ValidationError, match="严格递增"):
        build_purged_kfold(_samples(), calendar=["2024-01-03", "2024-01-02"], folds=2)
    with pytest.raises(ValidationError, match="交易日不足"):
        build_walk_forward(_samples().iloc[:3], calendar=_calendar()[:3], train_sessions=2, validation_sessions=1, test_sessions=1, step_sessions=1)


def test_explicit_calendar_year_fold_purges_cross_year_labels():
    from research_pipeline.research.validation import build_explicit_walk_forward
    dates=pd.to_datetime(["2019-12-27","2019-12-31","2020-01-02","2020-12-31","2021-01-04"])
    samples=pd.DataFrame({"sample_id":list("abcde"),"observation_time":dates,
        "label_start":dates,"label_end":dates+pd.Timedelta(days=2)})
    spec=[{"fold_id":"year2021","train":["2019-01-01","2019-12-31"],
        "validation":["2020-01-01","2020-12-31"],"test":["2021-01-01","2021-12-31"]}]
    result=build_explicit_walk_forward(samples,calendar=dates.date.tolist(),folds=spec)
    assert result.folds[0].train_ids==("a",)
    assert result.folds[0].test_ids==("e",)
    assert "b" in result.folds[0].purged_ids
    spec[0]["validation"]=["2019-12-01","2020-12-31"]
    with pytest.raises(ValidationError):build_explicit_walk_forward(samples,calendar=dates.date.tolist(),folds=spec)
