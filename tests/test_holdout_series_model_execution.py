"""隔离模型拟合，验收正式最终评价的研究系列文件账本。"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import json

import numpy as np
import pytest

from research_pipeline.platform import typed_canonical_hash
import research_pipeline.research.modeling.qlib as qlib_models
import research_pipeline.research.modeling.walk_forward as modeling
from test_qlib_model_integration import candidate, research_series
from test_walk_forward_model_mainline import _samples, _assert_consumed_series_rejects_variants


@pytest.mark.parametrize("failure_stage", [None, "load", "predict"])
def test_series_consumption_survives_design_and_snapshot_changes(tmp_path, monkeypatch, failure_stage):
    frame, sessions = _samples(64)
    development, holdout = frame.iloc[:54].copy(), frame.iloc[54:].copy()
    declaration = research_series(tmp_path)
    design = {"research_series": declaration, "candidate": candidate(), "root_seed": 7}
    ledger_root = tmp_path / "test-model" / "ledgers"
    calls = []

    def fit(train, valid, **kwargs):
        assert not list(ledger_root.glob("*/prepared.json"))
        assert not list(ledger_root.glob("*/opened.json"))
        assert not set(holdout.sample_id) & (set(train.sample_id) | set(valid.sample_id))
        calls.append("fit")
        return {"config_path": "bundles/holdout/0/config.json",
                "model_path": "bundles/holdout/0/model.pkl"}

    def preflight():
        assert calls == ["fit"]
        assert not list(ledger_root.glob("*/opened.json"))
        calls.append("preflight")
        return {"format": "dataframe", "rows": len(holdout)}

    def load():
        assert calls == ["fit", "preflight"]
        assert len(list(ledger_root.glob("*/prepared.json"))) == 1
        assert len(list(ledger_root.glob("*/opened.json"))) == 1
        calls.append("load")
        if failure_stage == "load":
            raise RuntimeError("模拟标签读取失败")
        return holdout.copy()

    def predict(root, row, samples, **kwargs):
        assert calls == ["fit", "preflight", "load"]
        assert samples.sample_id.tolist() == holdout.sample_id.tolist()
        calls.append("predict")
        if failure_stage == "predict":
            raise RuntimeError("模拟预测失败")
        return np.full(len(samples), 0.25)

    monkeypatch.setattr(modeling, "model_dependency_preflight", lambda *a, **k: {})
    monkeypatch.setattr(qlib_models, "fit_bundle", fit)
    monkeypatch.setattr(qlib_models, "predict_bundle", predict)
    monkeypatch.setattr(qlib_models, "evaluation_labels", lambda root, row, samples: samples.target.to_numpy())
    arguments = dict(development_samples=development, development_ids=tuple(development.sample_id),
        holdout_ids=tuple(holdout.sample_id), holdout_start=sessions[54].date().isoformat(),
        holdout_end=sessions[-1].date().isoformat(), feature_columns=("x1", "x2"),
        selected_candidate=candidate(), target_kind="regression", objective="neg_mean_squared_error",
        validation_sessions=10, output_root=tmp_path / "model", research_identity_hash=typed_canonical_hash(design),
        data_snapshot_hash="6" * 64, selection_hash="3" * 64, package_hash="4" * 64,
        implementation_hash="5" * 64, actor="test", reason="系列最终评价生命周期",
        unlock_at=datetime(2024, 1, 1, tzinfo=timezone.utc), fixed_clock=datetime(2024, 6, 1, tzinfo=timezone.utc),
        research_series=declaration, ledger_root=ledger_root, root_seed=7,
        holdout_preflight=preflight, holdout_loader=load)
    if failure_stage:
        message = "模拟标签读取失败" if failure_stage == "load" else "模拟预测失败"
        with pytest.raises(RuntimeError, match=message):
            modeling.evaluate_locked_holdout(**arguments)
    else:
        result = modeling.evaluate_locked_holdout(**arguments)
        assert result["status"] == "committed"
        assert len(result["predictions"]) == len(holdout)
        assert result["metric"] == pytest.approx(-np.mean((holdout.target.to_numpy() - 0.25) ** 2))
        assert [row["actual"] for row in result["predictions"]] == holdout.target.tolist()
    terminal = json.loads(next(ledger_root.glob("*/terminal.json")).read_text(encoding="utf-8"))
    assert terminal["status"] == ("consumed_failed" if failure_stage else "committed")
    plan = json.loads(next(ledger_root.glob("*/plan.json")).read_text(encoding="utf-8"))
    assert plan["freeze_payload"]["research_series"] == declaration
    assert plan["freeze_payload"]["aliases"]["run"] == typed_canonical_hash(design)
    series = json.loads(next(ledger_root.glob("*/series.json")).read_text(encoding="utf-8"))
    assert series["declaration"] == declaration
    assert series["frozen_ledgers"] == series["opening_ledgers"] == []
    expected_calls = ["fit", "preflight", "load"] + ([] if failure_stage == "load" else ["predict"])
    assert calls == expected_calls
    _assert_consumed_series_rejects_variants(arguments, tmp_path, monkeypatch)
    assert calls == expected_calls


def test_runtime_seals_series_with_the_real_holdout_lifecycle(tmp_path, monkeypatch):
    import pandas as pd

    from research_pipeline.platform import canonical_json
    from research_pipeline.research.validation import ValidationError
    import research_pipeline.runtime.walk_forward_model_execution as runtime
    from test_qlib_model_integration import _parameters, _read
    from test_qlib_sequence_runtime import source, split, BUDGET

    _, _, design = source(tmp_path)
    design.pop("sequence_step_len")
    design["research_series"] = research_series(tmp_path)
    metadata = split(tmp_path, design)
    parameters = _parameters()
    parameters.update(research_identity_hash=typed_canonical_hash(design),
        research_series_json=canonical_json(design["research_series"]), package_hash="4" * 64,
        implementation_hash="5" * 64, holdout_actor="test", holdout_reason="系列工件封存验收",
        holdout_unlock_at="2024-06-01T00:00:00Z", fixed_clock="2024-06-02T00:00:00Z")
    runtime._write_artifact(tmp_path / "selection",
        {"selection": pd.DataFrame([{"selected_parameters_json": canonical_json(candidate())}])},
        status="model_selection_succeeded", extra={
            "split_manifest_hash": metadata["split_manifest"]["manifest_hash"],
            "final_fit_contract": {key: parameters[key] for key in
                ("target_kind", "objective", "research_identity_hash", "thread_count")} | {"root_seed": 7},
            "selection": {"selection_hash": "3" * 64}})
    ledger_root = tmp_path / "test-model" / "ledgers"
    load_table = runtime._load_table
    target_reads = []

    def watch_target(root, table, **kwargs):
        if table == "labels":
            assert len(list(ledger_root.glob("*/opened.json"))) == 1
            target_reads.append(kwargs["columns"])
        return load_table(root, table, **kwargs)

    monkeypatch.setattr(runtime, "_load_table", watch_target)
    calls = []

    def fit(train, valid, **kwargs):
        assert not list(ledger_root.glob("*/opened.json"))
        calls.append("fit")
        config = Path(kwargs["output_root"]) / kwargs["bundle_path"] / "config.json"
        config.parent.mkdir(parents=True)
        config.write_text(canonical_json({"training_curve": []}), encoding="utf-8")
        return {"config_path": kwargs["bundle_path"] + "/config.json",
                "model_path": kwargs["bundle_path"] + "/model.pkl"}

    def predict(root, row, samples, **kwargs):
        assert calls == ["fit"] and len(list(ledger_root.glob("*/opened.json"))) == 1
        calls.append("predict")
        return np.full(len(samples), 0.25)

    monkeypatch.setattr(modeling, "model_dependency_preflight", lambda *a, **k: {})
    monkeypatch.setattr(qlib_models, "fit_bundle", fit)
    monkeypatch.setattr(qlib_models, "predict_bundle", predict)
    monkeypatch.setattr(qlib_models, "evaluation_labels", lambda root, row, samples: samples.target.to_numpy())
    arguments = dict(split_root=tmp_path / "split", selection_root=tmp_path / "selection",
        feature_root=tmp_path / "features", label_root=tmp_path / "labels", parameters=parameters,
        output_root=tmp_path / "holdout", ledger_root=ledger_root, root_seed=7, max_memory_bytes=BUDGET)
    result = runtime.execute_model_locked_holdout_artifact(**arguments)
    assert result["status"] == "model_locked_holdout_succeeded"
    predictions = _read(tmp_path / "holdout", "holdout_predictions")
    assert len(predictions) == 30
    assert len(target_reads) == 1 and metadata["target_field"] in target_reads[0]
    assert set(predictions.sample_id) == set(_read(tmp_path / "split", "holdout_index").sample_id)
    receipt = _read(tmp_path / "holdout", "holdout_receipt").iloc[0]
    assert receipt.status == "committed"
    names = {"plan", "prepared", "opened", "terminal", "series"}
    sealed_root = tmp_path / "holdout" / "holdout-ledger"
    assert {path.stem for path in sealed_root.glob("*.json")} == names
    persistent = ledger_root / receipt.holdout_identity_hash
    sealed = {}
    for name in names:
        path = sealed_root / (name + ".json")
        assert path.read_bytes() == (persistent / path.name).read_bytes()
        sealed[name] = json.loads(path.read_text(encoding="utf-8"))
    assert sealed["plan"]["freeze_payload"]["aliases"]["run"] == typed_canonical_hash(design)
    assert sealed["series"]["declaration"] == design["research_series"]
    with pytest.raises(ValidationError, match="已经 prepared/opened"):
        runtime.execute_model_locked_holdout_artifact(**arguments)
    assert calls == ["fit", "predict"]
