"""模型候选窗口、标签窄表及父进程输入释放的无数据库验收。"""
from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import json
import sys
from types import ModuleType, SimpleNamespace
import weakref

import numpy as np
import pandas as pd
import pytest

from research_pipeline.research.dataframe_budget import PandasFrameBudget, pandas_frame_bytes
from research_pipeline.research.modeling.inputs import ModelMainlineError, QlibModelError, qlib_label_matrix, qlib_matrix
from research_pipeline.research.modeling import gru, qlib
from research_pipeline.runtime import walk_forward_model_execution as model
from research_pipeline.runtime import model_fit_parallel as parallel
from test_qlib_sequence_windows import fixture, COLUMNS
from test_model_fit_parallel import _prepare_split, _stub_fit
from test_qlib_model_integration import synthetic_samples


@pytest.fixture(autouse=True)
def deny_database(monkeypatch):
    import sqlite3
    import duckdb
    def denied(*args, **kwargs):
        pytest.fail("模型算法测试不得打开数据库")
    monkeypatch.setattr(sqlite3, "connect", denied)
    monkeypatch.setattr(sqlite3.dbapi2, "connect", denied)
    for name in ("connect", "default_connection", "sql", "query", "execute", "executemany"):
        monkeypatch.setattr(duckdb, name, denied)


def samples():
    frame, _ = synthetic_samples()
    return frame.sample(frac=1, random_state=19).reset_index(drop=True)


def test_label_only_matrix_matches_full_matrix_with_nan_and_shuffled_samples():
    frame = samples()
    expected = qlib_matrix(frame, ("x1", "x2"), label=True)[[("label", "target")]]
    actual = qlib_label_matrix(frame, ("x1", "x2"))
    pd.testing.assert_frame_equal(actual, expected)
    assert actual.memory_usage(deep=True).sum() < qlib_matrix(frame, ("x1", "x2"), label=True).memory_usage(deep=True).sum()


@pytest.mark.parametrize("change", ["sample_id", "entity_date", "pit", "feature_inf", "target_inf", "target_nan", "missing", "nonnumeric"])
def test_label_only_matrix_preserves_rejections(change):
    frame = samples()
    if change == "sample_id":
        frame.loc[1, "sample_id"] = frame.loc[0, "sample_id"]
    elif change == "entity_date":
        frame.loc[1, ["entity_id", "observation_session"]] = frame.loc[0, ["entity_id", "observation_session"]]
    elif change == "pit":
        frame.loc[0, "feature_available_time"] = frame.loc[0, "decision_time"] + pd.Timedelta(seconds=1)
    elif change in {"feature_inf", "nonnumeric"}:
        if change == "nonnumeric":
            frame["x1"] = frame.x1.astype(object)
        frame.loc[0, "x1"] = float("inf") if change == "feature_inf" else "bad"
    elif change in {"target_inf", "target_nan"}:
        frame.loc[0, "target"] = float("inf") if change == "target_inf" else float("nan")
    else:
        frame = frame.drop(columns="x2")
    with pytest.raises((QlibModelError, ValueError)) as expected:
        qlib_matrix(frame, ("x1", "x2"), label=True)
    with pytest.raises(type(expected.value)) as actual:
        qlib_label_matrix(frame, ("x1", "x2"))
    assert str(actual.value) == str(expected.value)


@pytest.mark.parametrize("learn", [False, True])
def test_evaluation_labels_preserves_processor_chain_and_input_order(tmp_path, monkeypatch, learn):
    frame = samples()
    paths = ["rank.pkl"] if learn else []
    (tmp_path / "config.json").write_text(json.dumps({"feature_columns": ["x1", "x2"],
        "processor_files": {"learn": paths}}), encoding="utf-8")
    calls = []
    class Serializable:
        @staticmethod
        def load(path):
            calls.append(path.name)
            def processor(data):
                assert data.columns.tolist() == [("label", "target")]
                result = data.copy()
                result[("label", "target")] = data[("label", "target")].groupby(level="datetime").rank(pct=True)
                return result
            return processor
    module = ModuleType("qlib.utils.serial")
    module.Serializable = Serializable
    monkeypatch.setitem(sys.modules, "qlib.utils.serial", module)
    expected = qlib_matrix(frame, ("x1", "x2"), label=True)[("label", "target")]
    if learn:
        expected = expected.groupby(level="datetime").rank(pct=True)
    wanted = pd.MultiIndex.from_arrays([pd.to_datetime(frame.observation_session, utc=True).dt.tz_localize(None), frame.entity_id], names=["datetime", "instrument"])
    np.testing.assert_array_equal(qlib.evaluation_labels(tmp_path, {"config_path": "config.json"}, frame), expected.reindex(wanted).to_numpy(float))
    assert calls == paths


@pytest.mark.parametrize("ids", [["c", "a"], ["a", "missing", "a"], []])
def test_indexed_fold_positions_keep_original_order_and_duplicate_semantics(ids):
    frame = pd.DataFrame({"sample_id": ["b", "a", "c", "a"]})
    metadata = {"split_manifest": {"folds": [{"train_ids": ids, "validation_ids": list(reversed(ids))}]}}
    budget = PandasFrameBudget(1024**2)
    actual = model._fit_fold_positions(frame, metadata, budget)
    for positions in actual[0]:
        np.testing.assert_array_equal(positions.position, np.flatnonzero(frame.sample_id.isin(ids)))
    assert budget.retained_bytes == sum(pandas_frame_bytes(item) for item in actual[0])


def test_fold_frame_indexing_matches_isin_for_both_roles(tmp_path, monkeypatch):
    split, _ = _prepare_split(tmp_path)
    original = pd.read_parquet(tmp_path / "split/samples").sample(frac=1, random_state=17).reset_index(drop=True)
    # 冻结实际物理行序及其记录身份，reader投影必须保留该序而非排序ID。
    metadata = model._read_artifact_metadata(tmp_path / 'split')
    metadata = model._write_artifact(tmp_path/'split', {'samples':original}, status=metadata['status'],
        extra={key:value for key,value in metadata.items() if key not in {'contract_version','status','row_counts','table_hashes','artifact_hash'}})
    for role in ("validation", "test"):
        budget = PandasFrameBudget(64 * 1024**2)
        for actual, fold in zip(model._fold_frames(tmp_path / "split", role, budget), split.folds):
            ids = fold.validation_ids if role == "validation" else fold.test_ids
            expected = original.loc[original.sample_id.isin(ids)].copy()
            expected["fold_id"], expected["fold_role"] = fold.fold_id, role
            pd.testing.assert_frame_equal(actual.reset_index(drop=True), expected.reset_index(drop=True))
        assert budget.retained_bytes == 0


def test_bound_window_cache_same_fold_matches_full_validation():
    raw, targets, calendar = fixture()
    from research_pipeline.research.modeling.sequence import build_sequence_windows
    full = build_sequence_windows(raw, targets, calendar_sessions=calendar, feature_columns=COLUMNS, step_len=3)
    frame = full.context.loc[full.context.observation_session.isin(calendar[2:6])].copy()
    frame["sample_id"] = frame.entity_id + frame.observation_session.map(lambda day: str(calendar.index(day)))
    frame["decision_time"] = pd.to_datetime(frame.observation_session, utc=True) + pd.Timedelta(hours=16)
    metadata = {"feature_columns": list(COLUMNS), "sequence": {"step_len": 3}}
    positions = ((pd.DataFrame({"position": np.arange(4)}), pd.DataFrame({"position": np.arange(4, 8)})),)
    budget = PandasFrameBudget(64 * 1024**2)
    actual = model._bind_sequence_context_for_fold(samples=frame, metadata=metadata, sequence_windows=full,
        budget=budget, fold_positions=positions, fold_index=0, sample_bytes=pandas_frame_bytes(frame))
    expected = gru.bind_windows(full, frame, COLUMNS, 3)
    for name in ("context", "targets", "members", "exclusions"):
        pd.testing.assert_frame_equal(getattr(actual, name), getattr(expected, name))
    model._release_bound_sequence_context(actual, budget)
    assert budget.retained_bytes == 0
    late = replace(full, context=full.context.copy())
    late.context.loc[0, "feature_available_time"] += pd.Timedelta(days=10)
    with pytest.raises(QlibModelError, match="尚不可见"):
        model._bind_sequence_context_for_fold(samples=frame, metadata=metadata, sequence_windows=late,
            budget=budget, fold_positions=positions, fold_index=0, sample_bytes=pandas_frame_bytes(frame))


def test_parallel_fit_releases_parent_samples_before_capacity_and_spawn(tmp_path, monkeypatch):
    _, parameters = _prepare_split(tmp_path)
    from research_pipeline.runtime.model_fold_inputs import FoldInputReader
    monkeypatch.setattr(FoldInputReader, 'samples', lambda *a, **k: pytest.fail('父进程不得加载候选宽输入'))
    monkeypatch.setattr(model, "model_dependency_preflight", lambda *a, **k: {"preflight_hash": "a" * 64, "thread_count": 1})
    observations = []
    def capacity(**kwargs):
        observations.append(kwargs["parent_input_bytes"])
        return {"actual_workers": 2}
    def run(tasks, **kwargs):
        assert all(item['split_root'] == str((tmp_path/'split').resolve()) for item in tasks)
        assert all('samples' not in item and 'windows' not in item for item in tasks)
        return [dict(candidate_id=item["candidate_id"], fold_id=str(item["fold_index"]), status="failed",
                     reason_code="insufficient_training_samples") for item in tasks]
    monkeypatch.setattr(parallel, "fit_parallel_capacity", capacity)
    monkeypatch.setattr(parallel, "run_fit_tasks", run)
    model.execute_model_fit_artifact(split_root=tmp_path / "split", parameters=parameters,
        output_root=tmp_path / "fit", root_seed=7, max_memory_bytes=8 * 1024**3,
        parallel_workers=2, cpu_slots=2, process_slots=6, max_temp_bytes=1024**3)
    assert len(observations) == 1


def test_lookup_engine_stays_budgeted_while_fold_outputs_accumulate(monkeypatch):
    frame = pd.DataFrame({"sample_id": [f"sample-{i}" for i in range(200)]})
    fold = {"train_ids": frame.sample_id.iloc[:100].tolist(),
            "validation_ids": frame.sample_id.iloc[100:150].tolist()}
    metadata = {"split_manifest": {"folds": [fold, fold]}}
    retained = []
    original = PandasFrameBudget.require_additional
    def require(self, size, *, label):
        if label == "fold 成员掩码与行索引":
            retained.append(self.retained_bytes)
        return original(self, size, label=label)
    monkeypatch.setattr(PandasFrameBudget, "require_additional", require)
    budget = PandasFrameBudget(1024**2)
    outputs = model._fit_fold_positions(frame, metadata, budget)
    assert len(retained) == 4 and retained[0] > pandas_frame_bytes(frame)
    assert all(right > left for left, right in zip(retained, retained[1:]))
    assert budget.retained_bytes == sum(pandas_frame_bytes(item) for roles in outputs for item in roles)


def test_worker_bound_cache_isolated_by_fold_and_frozen_input_session(tmp_path, monkeypatch):
    from test_qlib_sequence_runtime import source, split
    from test_model_fit_session import tasks_for
    _, _, parameters = source(tmp_path)
    split(tmp_path, parameters)
    metadata = model._read_artifact_metadata(tmp_path / "split")
    task = tasks_for(tmp_path, metadata, 1)[0]
    task["max_memory_bytes"] = 256 * 1024**2
    task["candidate"] = {"model": {"class": "GRU", "kwargs": {}}, "dataset": {"step_len": 3}}
    calls, seen = [], []
    original = gru.bind_windows
    def bind(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)
    def fit(train, valid, **kwargs):
        source, train_positions, valid_positions = kwargs['_fit_input']
        train, valid = source.iloc[train_positions], source.iloc[valid_positions]
        seen.append(kwargs["_bound_sequence_context"])
        train.iloc[0, train.columns.get_loc("x1__w1")] = -999
        output = Path(kwargs['output_root'])
        output.mkdir(exist_ok=True)
        (output/'fixture-config.json').write_text(json.dumps({'sequence':{'fixture':True}}))
        return {'config_path':'fixture-config.json'}
    monkeypatch.setattr(gru, "bind_windows", bind)
    monkeypatch.setattr(model, "fit_bundle", fit)
    session = {}
    for fold in (0, 0, 1, 1, 0):
        model._execute_spawn_fit({**task, "fold_index": fold, "_worker_session_inputs": session})
    assert len(calls) == 3
    assert seen[0] is seen[1] and seen[2] is seen[3]
    assert seen[0] is not seen[2] and seen[0] is not seen[4]
    model._execute_spawn_fit({**task, "_worker_session_inputs": {}})
    assert len(calls) == 4 and seen[-1] is not seen[4]
    cached = session["model_fit"]
    frames = [cached["samples"], *{id(item):item for roles in cached["positions"] for item in roles}.values()]
    frames += [getattr(cached["windows"], name) for name in ("context", "targets", "members", "exclusions")]
    assert cached['windows'] is cached['bound_sequence_context']
    assert cached["budget"].retained_bytes == sum(pandas_frame_bytes(item) for item in frames)


@pytest.mark.parametrize("mismatch", [False, True])
def test_fit_bundle_consumes_internal_binding_without_rebinding(tmp_path, monkeypatch, mismatch):
    from test_qlib_gru_contract import gru_candidate
    frame, _ = synthetic_samples()
    candidate = gru_candidate()
    step = candidate["dataset"]["step_len"]
    bound = SimpleNamespace(step_len=step + int(mismatch), feature_columns=("x1", "x2"))
    monkeypatch.setattr(gru, "require_sequence_environment", lambda: None)
    monkeypatch.setattr(gru, "bind_windows", lambda *a, **k: pytest.fail("同次已验证绑定不得重新绑定"))
    class ProcessorBoundary(Exception):
        pass
    original = qlib.importlib.import_module
    def stop(name):
        if name == "qlib.data.dataset.processor":
            raise ProcessorBoundary
        return original(name)
    monkeypatch.setattr(qlib.importlib, "import_module", stop)
    expected = QlibModelError if mismatch else ProcessorBoundary
    with pytest.raises(expected):
        qlib.fit_bundle(frame.iloc[:390], frame.iloc[400:490], candidate=candidate,
            feature_columns=("x1", "x2"), output_root=tmp_path, bundle_path="bundle",
            root_seed=7, fit_scope_ref="frozen-fold", sequence_context=object(),
            _bound_sequence_context=bound)


def test_fold_generator_drops_positions_before_yield_and_guards_allocation(tmp_path, monkeypatch):
    _prepare_split(tmp_path)
    monkeypatch.setattr(model, '_sample_position_index',
        lambda *a, **k: pytest.fail('年度reader投影不得重建全表ID查找索引'))
    budget = PandasFrameBudget(64 * 1024**2)
    iterator = model._fold_frames(tmp_path / "split", "validation", budget)
    next(iterator)
    assert "positions" not in iterator.gi_frame.f_locals
    iterator.close()
    assert budget.retained_bytes == 0

    from research_pipeline.research.dataframe_budget import PandasFrameBudgetError
    # 当前reader不构建全表ID查找；低预算应在Arrow转pandas分配前拒绝。
    denied_budget = PandasFrameBudget(1)
    with pytest.raises((PandasFrameBudgetError, ModelMainlineError), match='内存预算'):
        next(model._fold_frames(tmp_path / 'split', 'validation', denied_budget))
    assert denied_budget.retained_bytes == 0



@pytest.mark.parametrize("reject_first", [True, False])
def test_validation_prediction_checks_budget_before_binding_and_after_reservation(tmp_path, monkeypatch, reject_first):
    from research_pipeline.research.modeling.sequence import build_sequence_windows
    from research_pipeline.research.dataframe_budget import PandasFrameBudgetError
    raw, targets, calendar = fixture()
    windows = build_sequence_windows(raw, targets, calendar_sessions=calendar, feature_columns=COLUMNS, step_len=3)
    frame = pd.DataFrame({"fold_id": ["fold-0"]})
    candidate = {"model": {"class": "GRU", "kwargs": {}}, "dataset": {"step_len": 3}}
    (tmp_path / "config.json").write_text(json.dumps({"candidate": candidate, "feature_columns": list(COLUMNS)}), encoding="utf-8")
    models = pd.DataFrame([{"status": "fitted", "fold_id": "fold-0", "config_path": "config.json"}])
    metadata = {"artifact_hash": "input", "split_artifact_hash": "input", "search_manifest": {}, "objective": "mse"}
    monkeypatch.setattr(model, "_read_artifact_metadata", lambda *_: metadata)
    monkeypatch.setattr(model, "_load_table", lambda *a, **k: (models, metadata))
    monkeypatch.setattr(model, "load_runtime_windows", lambda *a, **k: windows)
    monkeypatch.setattr(model, "_fold_frames", lambda *a, **k: iter([frame]))
    checks = []
    retained_windows = sum(pandas_frame_bytes(getattr(windows, name)) for name in ("context", "targets", "members", "exclusions"))
    def check(current, spec, budget):
        checks.append(budget.retained_bytes)
        if reject_first or len(checks) == 2:
            raise PandasFrameBudgetError("序列预测工作集")
        return current
    monkeypatch.setattr(model, "sequence_for_candidate", check)
    def bind(*a, **k):
        assert not reject_first and len(checks) == 1
        return windows
    monkeypatch.setattr(gru, "bind_windows", bind)
    def consume(*a, **kwargs):
        list(kwargs["partitioned_tables"]["validation_predictions"])
    monkeypatch.setattr(model, "_write_partitioned_artifact", consume)
    monkeypatch.setattr(model, "predict_bundle", lambda *a, **k: pytest.fail("预算不足不得预测"))
    with pytest.raises(PandasFrameBudgetError, match="工作集"):
        model.execute_model_predict_artifact(split_root=tmp_path, model_root=tmp_path,
            output_root=tmp_path / "output", max_memory_bytes=64 * 1024**2)
    assert checks == ([0] if reject_first else [0, retained_windows])
