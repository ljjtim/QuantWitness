"""官方图模型的批次、未来标签隔离和封存源码恢复。"""
import json
from pathlib import Path
import shutil
import sys

import numpy as np
import pytest

from research_pipeline.extensions import (build_project_model_adapter, compile_project_operator_bundle,
    OperatorSpec, PortSpec, project_source_hash)
from research_pipeline.research.modeling.qlib import QlibModelError, fit_bundle, predict_bundle, normalize_candidates
from test_qlib_gru_integration import inputs


def _source(root):
    source = root / "source"
    source.mkdir()
    (source / "operator.py").write_text("def run(context, inputs, output):\n    return {}\n", encoding="utf-8")
    return source


def _spec(source):
    return OperatorSpec.build(operator_id="project.model-test", operator_version="1.0.0", input_ports=(),
        output_ports=(PortSpec("statistics", "project.model-statistics.v1"),), parameters=(), strategy_roles=(),
        resource_profile={"memory_bytes": 67108864, "cpu_slots": 1, "temp_bytes": 67108864, "wall_seconds": 60},
        determinism_mode="deterministic", seed_policy="none", code_hash=project_source_hash(source), pit_capabilities=())


def candidate():
    train, valid, test, windows, spec = inputs()
    spec["model"].update({"class": "GATs", "module_path": "qlib.contrib.model.pytorch_gats_ts"})
    spec["model"]["kwargs"].pop("batch_size", None)
    spec["model"]["kwargs"].update(base_model="LSTM", n_epochs=1, early_stop=1)
    return train, valid, test, windows, spec


def fit(root, values):
    train, valid, _, windows, spec = values
    return fit_bundle(train, valid, candidate=spec, feature_columns=windows.feature_columns,
        output_root=root, bundle_path="model", root_seed=7, fit_scope_ref="train-only", sequence_context=windows)


@pytest.mark.parametrize("depth", [0, True, 1.5, 2])
def test_native_graph_resource_depth_matches_official_model(depth):
    from research_pipeline.research.modeling.qlib import QlibModelError
    spec = candidate()[-1]
    spec["dataset"]["graph_layers"] = depth
    with pytest.raises(QlibModelError):
        normalize_candidates([spec])


def test_graph_resource_depth_is_not_allowed_for_sample_batches():
    from research_pipeline.research.modeling.qlib import QlibModelError
    spec = inputs()[-1]
    spec["dataset"]["graph_layers"] = 1
    with pytest.raises(QlibModelError, match="graph_layers"):
        normalize_candidates([spec])


def test_native_gat_daily_group_and_single_stock_prediction(tmp_path):
    values = candidate()
    row = fit(tmp_path, values)
    _, _, test, windows, spec = values
    predicted = predict_bundle(tmp_path, row, test, sequence_context=windows)
    changed = test.drop(columns=["target", "label_available_time", "label_start_time", "label_end_time"])
    np.testing.assert_array_equal(predicted, predict_bundle(tmp_path, row, changed, sequence_context=windows))
    one = predict_bundle(tmp_path, row, changed.iloc[:1], sequence_context=windows)
    assert one.shape == (1,) and np.isfinite(one).all()
    from dataclasses import replace
    entity = changed.iloc[0].entity_id
    targets = windows.targets.loc[windows.targets.entity_id == entity]
    single_windows = replace(windows, targets=targets,
        members=windows.members.loc[windows.members.sample_id.isin(targets.sample_id)])
    single_node = predict_bundle(tmp_path, row, changed.iloc[:1], sequence_context=single_windows)
    assert single_node.shape == (1,) and np.isfinite(single_node).all()
    config = json.loads((tmp_path / row["config_path"]).read_text())
    assert "batch_size" not in config["effective_model_kwargs"]
    assert config["training_curve"]
    assert config["upstream_sources"]


def test_native_gat_matches_official_training_weights(tmp_path):
    import torch
    from qlib.contrib.model.pytorch_gats_ts import GATs
    from qlib.utils.serial import Serializable
    from research_pipeline.research.modeling.gru import bind_windows, processed_dataset, cpu_execution, model_dataset
    import pandas as pd
    values = candidate()
    row = fit(tmp_path, values)
    train, valid, _, windows, _ = values
    config = json.loads((tmp_path / row["config_path"]).read_text())
    processors = {phase: [Serializable.load(tmp_path / name) for name in config["processor_files"][phase]]
                  for phase in ("infer", "learn")}
    bound = bind_windows(windows, pd.concat([train, valid]), windows.feature_columns, windows.step_len)
    dataset = processed_dataset(bound, processors=processors,
        segments={"train": train.sample_id.tolist(), "valid": valid.sample_id.tolist()},
        label_frame=pd.concat([train, valid]))
    dataset = model_dataset(dataset, values[-1])
    with cpu_execution():
        direct = GATs(**config["effective_model_kwargs"])
        direct.fit(dataset, save_path=str(tmp_path / "direct.pt"))
    expected = torch.load(tmp_path / config["weights_path"], weights_only=True)
    assert all(torch.equal(expected[name], value) for name, value in direct.GAT_model.state_dict().items())


def test_daily_graph_requested_subset_keeps_other_feature_nodes(tmp_path):
    values = candidate()
    row = fit(tmp_path, values)
    test, windows = values[2:4]
    all_predictions = predict_bundle(tmp_path, row, test, sequence_context=windows)
    for position in range(len(test)):
        one = predict_bundle(tmp_path, row, test.iloc[[position]], sequence_context=windows)
        np.testing.assert_array_equal(one, all_predictions[[position]])


def test_project_model_source_migration_and_tamper(tmp_path):
    from importlib.metadata import version
    source = _source(tmp_path)
    (source / "model.py").write_text(
        "from qlib.contrib.model.pytorch_gats_ts import GATs\nclass LocalGAT(GATs):\n    pass\n", encoding="utf-8")
    bundle = compile_project_operator_bundle(source_root=source, output_root=tmp_path / "bundles",
        project_id="model-example", operator_spec=_spec(source), entry_module="operator", entry_function="run",
        dependency_lock={"qlib": "0.9.7", "torch": version("torch")},
        registered_operator_specs=(), project_artifact_types=("project.model-statistics.v1",))
    adapter = build_project_model_adapter(bundle, "model", "LocalGAT")
    values = candidate()
    values[-1]["model"].update({"class": "ProjectQlibModel", "module_path": "research_pipeline.research.modeling.project_model"})
    values[-1]["model"]["kwargs"]["adapter"] = adapter
    result_root = tmp_path / "result"
    row = fit(result_root, values)
    expected = predict_bundle(result_root, row, values[2], sequence_context=values[3])
    relocated = tmp_path / "relocated"
    shutil.move(str(result_root), relocated)
    shutil.rmtree(bundle)
    for name in tuple(sys.modules):
        if name.startswith("_rp_model_"):
            del sys.modules[name]
    np.testing.assert_array_equal(expected, predict_bundle(relocated, row, values[2], sequence_context=values[3]))
    config = json.loads((relocated / row["config_path"]).read_text())
    archived = relocated / config["project_model"]["bundle_path"] / "sources/model.py"
    archived.write_text("changed = True\n", encoding="utf-8")
    with pytest.raises(QlibModelError, match="源码漂移"):
        predict_bundle(relocated, row, values[2], sequence_context=values[3])


def test_sample_tail_batch_and_rank_labels(tmp_path):
    train, valid, test, windows, spec = inputs("LSTM")
    spec["model"]["kwargs"].update(batch_size=4, n_epochs=1)
    spec["processors"]["learn"].append({"class": "CSRankNorm", "kwargs": {"fields_group": "label"}})
    values = train, valid, test, windows, spec
    normalize_candidates([spec])
    row = fit(tmp_path, values)
    prediction = predict_bundle(tmp_path, row, test, sequence_context=windows)
    assert len(prediction) == len(test)
    config = json.loads((tmp_path / row["config_path"]).read_text())
    assert config["training_label"] == "cross_sectional_rank"


@pytest.mark.parametrize("mutation", ["duplicate_step", "wrong_day", "late_member", "missing_lineage"])
def test_vectorized_window_binding_rejects_invalid_member_facts(mutation):
    from dataclasses import replace
    from research_pipeline.research.modeling.gru import bind_windows
    from research_pipeline.research.modeling.qlib import QlibModelError
    import pandas as pd
    train, _, _, windows, _ = inputs()
    sid = train.iloc[0].sample_id
    members = windows.members.copy()
    context = windows.context.copy()
    selected = members.index[members.sample_id == sid]
    if mutation == "duplicate_step":
        members.loc[selected[1], "step"] = members.loc[selected[0], "step"]
    elif mutation == "wrong_day":
        members.loc[selected[0], "context_index"] = members.loc[selected[-1], "context_index"]
    else:
        location = members.loc[selected[0], "context_index"]
        if mutation == "late_member":
            context.loc[context.context_index == location, "feature_available_time"] += pd.Timedelta(days=1000)
        else:
            context.loc[context.context_index == location, "feature_lineage_hash"] = None
    changed = replace(windows, members=members, context=context)
    with pytest.raises(QlibModelError):
        bind_windows(changed, train, windows.feature_columns, windows.step_len)


@pytest.mark.skipif(not __import__("torch").cuda.is_available(), reason="需要CUDA设备")
def test_native_gat_cuda_round_trip(tmp_path):
    import warnings
    import torch
    values = candidate()
    values[-1]["model"]["kwargs"]["GPU"] = 0
    row = fit(tmp_path, values)
    config = json.loads((tmp_path / row["config_path"]).read_text())
    before = torch.load(tmp_path / config["weights_path"], weights_only=True)
    with warnings.catch_warnings(record=True) as observed:
        warnings.simplefilter("always")
        prediction = predict_bundle(tmp_path, row, values[2], sequence_context=values[3])
    assert np.isfinite(prediction).all()
    assert not any("single contiguous chunk" in str(item.message) for item in observed)
    after = torch.load(tmp_path / config["weights_path"], weights_only=True)
    assert all(torch.equal(before[name], after[name]) for name in before)
