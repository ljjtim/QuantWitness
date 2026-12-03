"""Qlib 模型清单的显式封存和离线文件定位。"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform import canonical_json
from research_pipeline.results import ResultAssembler, ResultContractError, ResultSpec, ResultStore, ResultTableSpec
from research_pipeline.results.contracts import QLIB_MODEL_INVENTORY_SCHEMA_ID, ResultSupportFile
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from test_result_bundle import (
    HASH_A, HASH_B, HASH_C, HASH_D,
    _data_reference, _proof, _runtime_fixture, _spec,
)


def _model_result(
    tmp_path: Path, *, missing_processor: bool = False, select_models: bool = True,
    sequence: bool = False, missing_sequence_file: str | None = None,
    incomplete_sequence_manifest: bool = False,
    sequence_artifact_type: str = "research.model-fit.v2",
    sequence_schema: str = "research.qlib-sequence-model-bundle.v2",
    sequence_input_schema: str = "research.qlib-sequence-input.v2",
    project_model: bool = False, missing_project_file: str | None = None,
    shared_sequence: bool = False,
):
    run_root, result_root, _ = _runtime_fixture(tmp_path)
    record_path = run_root / "operator-dag-run.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    external = ExternalArtifactStore(run_root / "external-artifacts")
    model_specs = []
    keys = []
    for index in range(1):
        staging = external.prepare()
        (staging / "models").mkdir()
        (staging / "bundle").mkdir()
        config = {
            "schema": "research.qlib-model-bundle.v1",
            "model_path": "bundle/model.pkl",
            "processor_files": {"infer": ["bundle/processor.pkl"], "learn": []},
        }
        if project_model:
            project_path = "bundle/project-model/source"
            config["candidate"] = {"model": {"class": "ProjectQlibModel"}}
            config["project_model"] = {"bundle_path": project_path}
            for name in ("manifest.json", "dependency-lock.json", "COMMITTED", "sources/model.py"):
                if name == missing_project_file:
                    continue
                path = staging / project_path / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("{}" if name.endswith(".json") else "source", encoding="utf-8")
        if sequence:
            sequence_files = {name: f"bundle/sequence/{name}.parquet" for name in ("context", "targets", "members")}
            config.update(
                schema=sequence_schema,
                weights_path="bundle/weights.pt", sequence={"schema": sequence_input_schema, "files": sequence_files},
            )
            (staging / "bundle/sequence").mkdir()
            for name, path in sequence_files.items():
                if name != missing_sequence_file:
                    pq.write_table(pa.table({"sample_id": ["sample-1"]}), staging / path)
            if missing_sequence_file != "weights":
                (staging / "bundle/weights.pt").write_bytes(b"weights-state")
            if incomplete_sequence_manifest:
                sequence_files.pop("members")
            pq.write_table(pa.table({"unselected": [1]}), staging / "bundle/sequence/unselected.parquet")
        (staging / "result.json").write_text(canonical_json(config), encoding="utf-8")
        if shared_sequence:
            (staging / "second.json").write_text(canonical_json(config), encoding="utf-8")
        (staging / "bundle/model.pkl").write_bytes(b"model-state-" + bytes([index]))
        if not missing_processor:
            (staging / "bundle/processor.pkl").write_bytes(b"processor-state")
        (staging / "unselected.pkl").write_bytes(b"not-delivered")
        pq.write_table(pa.Table.from_pylist([
            {"status": "fitted", "model_path": "bundle/model.pkl", "config_path": "result.json"},
            {"status": "failed", "model_path": None, "config_path": None},
            *([{"status": "fitted", "model_path": "bundle/model.pkl", "config_path": "second.json"}]
              if shared_sequence else []),
        ]), staging / "models/part-0.parquet")
        port = f"models_{index}"
        artifact_type = sequence_artifact_type if sequence else "research.qlib-models.v1"
        commit = external.commit(staging, artifact_name=port, artifact_type=artifact_type)
        keys.append(commit.semantic_hash)
        record["outputs"]["statistics"][port] = commit.artifact_ref.to_dict()
        model_specs.append(ResultTableSpec(
            port, "diagnostic", "statistics", port,
            artifact_type, QLIB_MODEL_INVENTORY_SCHEMA_ID, "models",
        ))
    record_path.write_text(canonical_json(record), encoding="utf-8")
    bundle, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C,
        result_spec=ResultSpec.build((*_spec().tables, *(model_specs if select_models else ()))),
        catalog_hashes={"prices": HASH_D}, data_references={"prices": _data_reference()},
        metric_proofs=(_proof(),), implementation_manifest_hash=HASH_A,
        claim_level="research_observation",
        formal_input_request_ids=("prices",),
        input_claim_ceilings={"prices": "research_observation"},
    )
    return run_root, result_root, bundle, directory, keys


def test_shared_sequence_support_is_sealed_once_and_migrates(tmp_path):
    run, result_root, bundle, directory, keys = _model_result(
        tmp_path, sequence=True, shared_sequence=True,
    )
    for name in ("context", "targets", "members"):
        path = f"bundle/sequence/{name}.parquet"
        assert sum(item.artifact_key == keys[0] and item.source_path == path
                   for item in bundle.support_files) == 1
    migrated = tmp_path / "migrated-results"
    shutil.copytree(result_root, migrated)
    store = ResultStore(migrated)
    for config_path in ("result.json", "second.json"):
        config = json.loads(store.read_support_bytes(bundle, artifact_key=keys[0], source_path=config_path))
        for path in config["sequence"]["files"].values():
            assert store.read_support_bytes(bundle, artifact_key=keys[0], source_path=path)


def test_project_model_result_seals_source_closure(tmp_path: Path) -> None:
    _, result_root, bundle, directory, keys = _model_result(tmp_path, project_model=True)
    store = ResultStore(result_root)
    assert store.verify(directory) == bundle
    for name in ("manifest.json", "dependency-lock.json", "COMMITTED", "sources/model.py"):
        path = "bundle/project-model/source/" + name
        assert store.read_support_bytes(bundle, artifact_key=keys[0], source_path=path)


@pytest.mark.parametrize("missing", ["manifest.json", "COMMITTED", "sources/model.py"])
def test_project_model_result_rejects_incomplete_source(tmp_path: Path, missing: str) -> None:
    with pytest.raises(ResultContractError, match="项目模型源码闭包"):
        _model_result(tmp_path, project_model=True, missing_project_file=missing)


def test_qlib_result_seals_explicit_files_and_survives_runtime_removal(tmp_path: Path) -> None:
    run_root, result_root, bundle, directory, keys = _model_result(tmp_path)
    supports = {(item.artifact_key, item.source_path) for item in bundle.support_files}
    for key in keys:
        assert (key, "result.json") in supports
        assert (key, "bundle/model.pkl") in supports
        assert (key, "bundle/processor.pkl") in supports
        assert (key, "unselected.pkl") not in supports
    # 只删除此测试在 tmp_path 内创建的运行目录。
    assert run_root.resolve().is_relative_to(tmp_path.resolve())
    shutil.rmtree(run_root)
    store = ResultStore(result_root)
    assert store.verify(directory) == bundle
    for index, key in enumerate(keys):
        assert store.read_support_bytes(
            bundle, artifact_key=key, source_path="bundle/model.pkl",
        ) == b"model-state-" + bytes([index])
    assert json.loads(store.read_support_bytes(
        bundle, artifact_key=keys[0], source_path="result.json",
    ))["model_path"] == "bundle/model.pkl"
    assert json.loads(store.read_artifact_bytes(bundle, relative_path="result.json"))["model_path"] == "bundle/model.pkl"


def test_qlib_result_rejects_missing_referenced_processor(tmp_path: Path) -> None:
    with pytest.raises(ResultContractError, match="未提交文件"):
        _model_result(tmp_path, missing_processor=True)


def test_qlib_files_are_not_selected_without_inventory(tmp_path: Path) -> None:
    _, _, bundle, _, keys = _model_result(tmp_path, select_models=False)
    assert all(item.artifact_key not in keys for item in bundle.support_files)


def test_qlib_result_rejects_tampered_model(tmp_path: Path) -> None:
    _, result_root, bundle, directory, keys = _model_result(tmp_path)
    (directory / f"support/{keys[0]}/bundle/model.pkl").write_bytes(b"modified")
    with pytest.raises(ResultContractError):
        ResultStore(result_root).read_support_bytes(
            bundle, artifact_key=keys[0], source_path="bundle/model.pkl",
        )



@pytest.mark.parametrize("model_class", ["LinearModel", "LGBModel", "XGBModel", "GeneratedModel"])
def test_real_qlib_model_predicts_from_sealed_result_after_runtime_removal(
    tmp_path: Path, monkeypatch, model_class: str,
) -> None:
    """模型根迁入 support 后，配置相对路径保持可加载且预测不再拟合。"""
    import numpy as np
    import pandas as pd

    pytest.importorskip("qlib")
    if model_class == "LGBModel":
        pytest.importorskip("lightgbm")
    elif model_class == "XGBModel":
        pytest.importorskip("xgboost")
    from research_pipeline.research.modeling.qlib import MODEL_CLASSES, fit_bundle, predict_bundle
    from qlib.data.dataset import processor

    sessions = pd.bdate_range("2020-01-02", periods=10)
    records = []
    for day, session in enumerate(sessions):
        for asset in range(10):
            records.append({
                "sample_id": f"{day}-{asset}", "entity_id": f"S{asset}",
                "observation_session": session,
                "decision_time": session + pd.Timedelta(hours=16),
                "label_available_time": session + pd.Timedelta(hours=18),
                "label_end_time": session + pd.Timedelta(hours=18),
                "feature_a": float(asset + day / 3),
                "feature_b": np.sin(asset + day),
                "target": float(asset) / 100 + np.sin(asset + day) / 50,
            })
    frame = pd.DataFrame(records)
    train = frame[frame["observation_session"] <= sessions[5]]
    valid = frame[frame["observation_session"].between(sessions[6], sessions[7])]
    infer = frame[frame["observation_session"] >= sessions[8]].drop(columns="target")
    candidate = {
        "candidate_id": model_class,
        "model": {
            "class": model_class, "module_path": MODEL_CLASSES[model_class],
            "kwargs": {"estimator": "ridge", "alpha": 0.1} if model_class == "LinearModel" else {},
        },
        "processors": {
            "infer": [
                {"class": "RobustZScoreNorm", "kwargs": {"fields_group": "feature"}},
                {"class": "Fillna", "kwargs": {"fields_group": "feature", "fill_value": 0}},
            ],
            "learn": [],
        },
        "fit": {} if model_class == "LinearModel" else {
            "num_boost_round": 3, "early_stopping_rounds": None,
        },
    }
    if model_class == "GeneratedModel":
        candidate["model"]["kwargs"] = {
            "definition": {"nodes": [{"inputs": [-1], "width": 2, "activation": "tanh"},
                                     {"inputs": [-1, 0], "width": 1, "activation": "identity"}]},
            "epochs": 2, "learning_rate": 0.01, "early_stop": 1, "l2": 0.0,
        }
        candidate["fit"] = {}
    run_root, result_root, _ = _runtime_fixture(tmp_path)
    external = ExternalArtifactStore(run_root / "external-artifacts")
    staging = external.prepare()
    row = fit_bundle(
        train, valid, candidate=candidate, feature_columns=("feature_a", "feature_b"),
        output_root=staging, bundle_path="bundles/000000", root_seed=7,
        fit_scope_ref="synthetic-train-only",
    )
    row.update(status="fitted", candidate_id=model_class, fold_id="fold-0")
    expected = predict_bundle(staging, row, infer)
    (staging / "models").mkdir()
    pq.write_table(pa.Table.from_pylist([row]), staging / "models/part-0.parquet")
    commit = external.commit(staging, artifact_name="models", artifact_type="research.model-fit.v2")
    record_path = run_root / "operator-dag-run.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["outputs"]["statistics"]["models"] = commit.artifact_ref.to_dict()
    record_path.write_text(canonical_json(record), encoding="utf-8")
    spec = ResultSpec.build((*_spec().tables, ResultTableSpec(
        "model_inventory", "diagnostic", "statistics", "models",
        "research.model-fit.v2", QLIB_MODEL_INVENTORY_SCHEMA_ID, "models",
    )))
    bundle, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=spec, catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A,
        claim_level="research_observation",
        formal_input_request_ids=("prices",),
        input_claim_ceilings={"prices": "research_observation"},
    )
    assert run_root.resolve().is_relative_to(tmp_path.resolve())
    shutil.rmtree(run_root)
    store = ResultStore(result_root)
    snapshot = store.open_snapshot(directory, schema_ids=(QLIB_MODEL_INVENTORY_SCHEMA_ID,))
    manifest = snapshot.table_manifest(QLIB_MODEL_INVENTORY_SCHEMA_ID)
    restored_row = snapshot.tables[QLIB_MODEL_INVENTORY_SCHEMA_ID].to_pylist()[0]
    model_root = directory / "support" / manifest.artifact_key

    def reject_refit(*args, **kwargs):
        raise AssertionError("Result 预测不得重新拟合处理器")

    monkeypatch.setattr(processor.RobustZScoreNorm, "fit", reject_refit)
    monkeypatch.setattr(processor.Fillna, "fit", reject_refit)
    actual = predict_bundle(model_root, restored_row, infer)
    np.testing.assert_allclose(actual, expected, rtol=0, atol=0)
    assert store.read_support_bytes(
        bundle, artifact_key=manifest.artifact_key, source_path=restored_row["config_path"],
    ) == (model_root / restored_row["config_path"]).read_bytes()

@pytest.mark.parametrize('missing', [False, True])
def test_model_diagnostics_seals_complete_holdout_ledger(tmp_path: Path, missing: bool) -> None:
    """预测诊断必须随Result带走一次性holdout的四阶段原始记录。"""
    from types import SimpleNamespace

    external = ExternalArtifactStore(tmp_path / 'artifacts')
    staging = external.prepare()
    ledger = staging / 'holdout-ledger'
    ledger.mkdir()
    names = ('plan', 'prepared', 'opened') if missing else ('plan', 'prepared', 'opened', 'terminal')
    for name in names:
        (ledger / f'{name}.json').write_text(canonical_json({'stage': name}), encoding='utf-8')
    commit = external.commit(staging, artifact_name='holdout', artifact_type='research.model-locked-holdout.v2')
    table = SimpleNamespace(artifact_key=commit.semantic_hash, artifact_type=commit.artifact_type, schema_id='test.holdout.v1')
    from research_pipeline.results.artifact_reader import ExternalArtifactReader
    reader = ExternalArtifactReader(external.root)
    committed_snapshot = reader.inspect(commit.semantic_hash)
    kwargs = dict(external=reader, tables=(table,), include_model_ledger=True)
    if missing:
        with pytest.raises(ResultContractError, match='完整 holdout 账本'):
            ResultAssembler._support_files(SimpleNamespace(tables=()), {commit.semantic_hash: committed_snapshot}, **kwargs)
    else:
        supports = ResultAssembler._support_files(SimpleNamespace(tables=()), {commit.semantic_hash: committed_snapshot}, **kwargs)
        assert {(item.artifact_key, item.source_path) for item in supports} == {
            (commit.semantic_hash, f'holdout-ledger/{name}.json') for name in names
        }




@pytest.mark.parametrize("artifact_type", ["research.model-fit.v2", "project.qlib_demo.summary.v1"])
def test_gru_result_seals_weights_and_windows_for_offline_loading(tmp_path: Path, artifact_type: str) -> None:
    """模型权重、处理器和完整窗口随 Result 保存，移除运行目录后仍可读取。"""

    run_root, result_root, bundle, directory, keys = _model_result(
        tmp_path, sequence=True, sequence_artifact_type=artifact_type,
    )
    key = keys[0]
    selected = {item.source_path for item in bundle.support_files if item.artifact_key == key}
    expected_windows = {f"bundle/sequence/{name}.parquet" for name in ("context", "targets", "members")}
    assert selected == {"result.json", "bundle/model.pkl", "bundle/processor.pkl", "bundle/weights.pt", *expected_windows}
    assert run_root.resolve().is_relative_to(tmp_path.resolve())
    shutil.rmtree(run_root)
    store = ResultStore(result_root)
    support_paths = {item.relative_path for item in bundle.support_files}
    assert support_paths == {f"support/{key}/{name}" for name in selected}
    snapshot = store.open_snapshot(
        directory, schema_ids=(QLIB_MODEL_INVENTORY_SCHEMA_ID,),
        support_paths=tuple(sorted(support_paths)),
    )
    assert set(snapshot.support_bytes) == support_paths
    for path in expected_windows:
        table = pq.read_table(pa.BufferReader(snapshot.support_bytes[f"support/{key}/{path}"]))
        assert table.to_pylist() == [{"sample_id": "sample-1"}]
    assert store.read_support_bytes(bundle, artifact_key=key, source_path="bundle/weights.pt") == b"weights-state"


@pytest.mark.parametrize("missing", ["weights", "context", "targets", "members"])
def test_gru_result_rejects_uncommitted_sequence_files(tmp_path: Path, missing: str) -> None:
    with pytest.raises(ResultContractError, match="未提交文件"):
        _model_result(tmp_path, sequence=True, missing_sequence_file=missing)


def test_gru_result_rejects_incomplete_window_manifest(tmp_path: Path) -> None:
    with pytest.raises(ResultContractError, match="缺少窗口文件清单"):
        _model_result(tmp_path, sequence=True, incomplete_sequence_manifest=True)




@pytest.mark.parametrize("path", [
    "models/part-0.parquet", "bundle/context.parquet", "bundle/sequence/part-0.parquet",
    "bundle/sequence/context/part-0.parquet", "bundle/sequence/unselected.parquet",
])
def test_result_support_file_rejects_general_parquet_tables(path: str) -> None:
    """固定窗口事实之外的列式表必须使用正式表合同。"""

    with pytest.raises(ResultContractError, match="不能代替正式 Parquet 表"):
        ResultSupportFile(
            artifact_key=HASH_A, artifact_type="project.qlib_demo.summary.v1",
            source_path=path, relative_path=f"support/{HASH_A}/{path}", content_hash=HASH_B,
        )


@pytest.mark.parametrize("options", [
    {"sequence_schema": "research.qlib-sequence-model-bundle.v1"},
    {"sequence_input_schema": "research.qlib-sequence-input.v1"},
])
def test_result_rejects_retired_sequence_contracts(tmp_path, options):
    with pytest.raises(ResultContractError, match="schema 不受支持|缺少窗口文件清单"):
        _model_result(tmp_path, sequence=True, **options)
