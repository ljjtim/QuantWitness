"""正式模型六阶段输出、预测指标口径和持久 holdout 绑定。"""
import json
from statistics import fmean

import pytest

from research_pipeline.platform import canonical_json, typed_canonical_hash
import research_pipeline.runtime.walk_forward_model_execution as runtime
from test_qlib_sequence_runtime import source, split, BUDGET
from test_qlib_model_integration import candidate, _parameters, _read, research_series


@pytest.fixture(scope="module")
def reference_result(tmp_path_factory):
    root = tmp_path_factory.mktemp("table-reference-model")
    _, _, design = source(root)
    design.pop("sequence_step_len")
    metadata = split(root, design)
    parameters = _parameters()
    spec = candidate()
    parameters["candidate_jsons"] = [canonical_json(spec)]
    cid = "candidate_" + typed_canonical_hash(spec)[:16]
    design.update(split_calendar_sessions=design["calendar_sessions"], root_seed=7,
                  feature_columns=metadata["feature_columns"], candidate_ids=[cid],
                  candidate_parameters_json=canonical_json({cid: spec}))
    design["research_series"] = research_series(root)
    parameters["research_identity_hash"] = typed_canonical_hash(design)
    runtime.execute_model_fit_artifact(split_root=root/"split", parameters=parameters,
        output_root=root/"fit", root_seed=7, max_memory_bytes=BUDGET)
    runtime.execute_model_predict_artifact(split_root=root/"split", model_root=root/"fit",
        output_root=root/"predict", max_memory_bytes=BUDGET)
    runtime.execute_model_fold_metrics_artifact(prediction_root=root/"predict", model_root=root/"fit",
        parameters=parameters, output_root=root/"fold-metrics", max_memory_bytes=BUDGET)
    runtime.execute_model_selection_artifact(metrics_root=root/"fold-metrics", split_root=root/"split",
        model_root=root/"fit", parameters=parameters, output_root=root/"selection", max_memory_bytes=BUDGET)
    parameters.update(package_hash="4"*64, implementation_hash="5"*64, holdout_actor="test",
        research_series_json=canonical_json(design["research_series"]), holdout_reason="模型事实引用验收", holdout_unlock_at="2024-06-01T00:00:00Z", fixed_clock="2024-06-02T00:00:00Z")
    runtime.execute_model_locked_holdout_artifact(split_root=root/"split", selection_root=root/"selection",
        feature_root=root/"features", label_root=root/"labels", parameters=parameters,
        output_root=root/"holdout", ledger_root=root/"test-model"/"ledgers", root_seed=7, max_memory_bytes=BUDGET)
    def rows(port, name):
        return _read(root/port, name).to_dict("records")
    tables = {name: rows("split", name) for name in ("samples", "split_audit", "holdout_index")}
    for port, names in (("fit", ("fit_audit",)), ("predict", ("validation_predictions",)),
                        ("selection", ("selection", "test_predictions", "fold_selections")),
                        ("holdout", ("holdout_predictions", "holdout_receipt"))):
        tables.update({name: rows(port, name) for name in names})
    tables.update(features=rows("features", "features"), labels=rows("labels", "labels"),
                  raw_sources=[{"kind": "feature", "record_json": "{}"}],
                  study_design=[{"design_json": canonical_json(design)}])
    ledger = {name: json.loads((root / "holdout/holdout-ledger" / f"{name}.json").read_text(encoding="utf-8"))
        for name in ("plan", "prepared", "opened", "terminal", "series")}
    return root, design, tables, ledger


def test_model_reference_facts_keep_formal_runtime_outputs(reference_result):
    root, design, tables, ledger = reference_result
    assert tables["samples"] and tables["validation_predictions"]
    assert tables["test_predictions"] and tables["holdout_predictions"]
    receipt, = tables["holdout_receipt"]
    predictions = tables["holdout_predictions"]
    expected = -fmean((row["prediction"] - row["actual"]) ** 2 for row in predictions)
    assert receipt["metric"] == pytest.approx(expected)
    assert ledger["plan"]["freeze_payload"]["aliases"]["run"] == typed_canonical_hash(design)
    assert ledger["series"]["declaration"] == design["research_series"]
    assert ledger["terminal"]["status"] == "committed"
    assert ledger["terminal"]["opened_hash"] == ledger["opened"]["opened_hash"]
    assert {row["sample_id"] for row in predictions} == {
        row["sample_id"] for row in tables["holdout_index"]}
