"""worker会话输入复用与资源采样的无数据库确定性验收。"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from research_pipeline.platform import typed_canonical_hash
from research_pipeline.runtime import logical_table_verification as verification
from research_pipeline.research.dataframe_budget import pandas_frame_bytes
from research_pipeline.research.modeling import ModelMainlineError
from research_pipeline.runtime import model_fit_parallel as parallel
from research_pipeline.runtime import walk_forward_model_execution as model
from test_model_fit_parallel import _prepare_split, _deny_database, _capacity, _run_probe, _require_workers_exited


def tasks_for(root, metadata, count=12):
    return [dict(split_root=str(root / "split"), split_artifact_hash=metadata["artifact_hash"],
                 candidate={"model": {"class": "LinearModel"}}, candidate_id=f"candidate-{index // 2}",
                 fold_index=index % 2, candidate_index=index // 2, fit_scope_ref=f"scope-{index}",
                 output_root=str(root / "output"), root_seed=7, max_memory_bytes=128 * 1024**2)
            for index in range(count)]


def metadata_for(root):
    return model._read_artifact_metadata(root / "split")


def add_windows(root):
    samples, metadata = model._load_table(root / "split", "samples",
        frame_budget=model.PandasFrameBudget(128 * 1024**2))
    tables = {"samples": samples, "split_audit": pd.read_parquet(root / "split/split_audit"),
        "sequence_context": pd.DataFrame({"context_index": np.arange(4), "entity_id": ["a"] * 4, "x1": [1.] * 4}),
        "sequence_targets": pd.DataFrame({"sample_id": samples.sample_id}),
        "sequence_members": pd.DataFrame({"sample_id": samples.sample_id, "step": 0,
                                           "context_index": np.zeros(len(samples), dtype="int64")}),
        "sequence_exclusions": pd.DataFrame({"sample_id": ["warmup-only"], "reason_code": ["insufficient_history"]})}
    extra = {name: value for name, value in metadata.items()
             if name not in {"contract_version", "status", "row_counts", "table_hashes", "table_partitions", "table_hash_modes", "artifact_hash"}}
    from research_pipeline.runtime.model_sequence import SEQUENCE_ARTIFACT_SCHEMA
    extra["sequence"] = dict(schema=SEQUENCE_ARTIFACT_SCHEMA, step_len=2,
        feature_columns=metadata["feature_columns"], calendar_sessions=["2024-01-02", "2024-01-03"],
        missing_policy="complete_window", candidate_sample_policy="shared_complete_endpoints")
    return model._write_artifact(root / "split", tables, status=metadata["status"], extra=extra)


@pytest.mark.parametrize("sequence", [False, True])
def test_twelve_tasks_load_and_hash_once_per_worker_session(tmp_path, monkeypatch, sequence):
    _prepare_split(tmp_path)
    metadata = add_windows(tmp_path) if sequence else metadata_for(tmp_path)
    loads, hashes, row_indexes, candidates = [], [], [], []
    original_load, original_hash, original_positions = model._load_table, verification.parquet_descriptor, model._fit_fold_positions

    def load(root, name, **kwargs):
        loads.append(name)
        return original_load(root, name, **kwargs)

    def hash_file(path):
        hashes.append(path.parent.name)
        return original_hash(path)

    def positions(*args):
        row_indexes.append(1)
        return original_positions(*args)

    def fit(train, valid, **kwargs):
        source, train_positions, valid_positions = kwargs['_fit_input']
        train, valid = source.iloc[train_positions], source.iloc[valid_positions]
        assert train.x1.iloc[0] != -999
        candidates.append(kwargs["candidate"])
        train.iloc[0, train.columns.get_loc("x1")] = -999
        valid.iloc[0, valid.columns.get_loc("x1")] = -999
        return {"fit_scope_ref": kwargs["fit_scope_ref"]}

    monkeypatch.setattr(model, "_load_table", load)
    monkeypatch.setattr(verification, "parquet_descriptor", hash_file)
    monkeypatch.setattr(model, "_fit_fold_positions", positions)
    monkeypatch.setattr(model, "fit_bundle", fit)
    session = {}
    for task in tasks_for(tmp_path, metadata):
        model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    expected = ["samples"] + (["sequence_context", "sequence_targets", "sequence_members", "sequence_exclusions"] if sequence else [])
    assert loads == [] and sorted(hashes) == sorted(expected)
    assert len(row_indexes) == 12 and len(candidates) == 12
    cached = session["model_fit"]
    assert cached["samples"].x1.iloc[0] != -999
    frames = [cached["samples"], *cached["positions"][0]]
    if sequence:
        frames += [getattr(cached["windows"], name) for name in ("context", "targets", "members", "exclusions")]
    assert cached["budget"].retained_bytes == sum(pandas_frame_bytes(frame) for frame in frames)


def test_new_worker_session_revalidates_corrupted_parquet(tmp_path, monkeypatch):
    _prepare_split(tmp_path)
    task = tasks_for(tmp_path, metadata_for(tmp_path), 1)[0]
    monkeypatch.setattr(model, "fit_bundle", lambda *a, **k: {})
    session = {}
    model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    path = tmp_path / "split/samples/part-00000.parquet"
    changed = pd.read_parquet(path)
    changed.loc[0, "x1"] += 1
    changed.to_parquet(path, index=False)
    # 当前会话继续消费已经完整核验的内存快照，不重新读取磁盘。
    model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    with pytest.raises(ModelMainlineError, match="发生漂移"):
        model._execute_spawn_fit({**task, "_worker_session_inputs": {}})


def test_changed_identity_cannot_hit_cached_input(tmp_path, monkeypatch):
    _prepare_split(tmp_path)
    metadata = metadata_for(tmp_path)
    task = tasks_for(tmp_path, metadata, 1)[0]
    monkeypatch.setattr(model, "fit_bundle", lambda *a, **k: {})
    session = {}
    model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    cached = session["model_fit"]
    metadata["semantics_hash"] = "f" * 64
    path = tmp_path / "split/artifact-metadata.json"
    path.write_text(json.dumps(metadata), encoding="utf-8")
    with pytest.raises(ModelMainlineError, match="元数据身份发生漂移"):
        model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    metadata["artifact_hash"] = typed_canonical_hash({k: v for k, v in metadata.items() if k != "artifact_hash"})
    path.write_text(json.dumps(metadata), encoding="utf-8")
    with pytest.raises(ModelMainlineError, match="身份发生变化"):
        model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    model._execute_spawn_fit({**task, "split_artifact_hash": metadata["artifact_hash"], "_worker_session_inputs": session})
    assert session["model_fit"] is not cached
    assert set(session) == {"model_fit", "fold_reader"}


def test_cached_inputs_and_fold_indexes_remain_under_memory_budget(tmp_path, monkeypatch):
    _prepare_split(tmp_path)
    task = tasks_for(tmp_path, metadata_for(tmp_path), 1)[0]
    monkeypatch.setattr(model, "fit_bundle", lambda *a, **k: {})
    session = {}
    model._execute_spawn_fit({**task, "_worker_session_inputs": session})
    retained = session["model_fit"]["budget"].retained_bytes
    from research_pipeline.research.dataframe_budget import PandasFrameBudgetError
    with pytest.raises((ModelMainlineError, PandasFrameBudgetError), match="内存预算"):
        model._execute_spawn_fit({**task, "max_memory_bytes": retained - 1, "_worker_session_inputs": session})
    assert "model_fit" not in session


def _spawn_session_probe(task):
    original = model._verify_fold_table
    session = task["_worker_session_inputs"]
    counts = session.setdefault("probe_counts", [])

    def load(root, name, *args, **kwargs):
        counts.append(name)
        return original(root, name, *args, **kwargs)

    model._verify_fold_table = load
    model.fit_bundle = lambda *a, **k: {}
    try:
        row = model._execute_spawn_fit(task)
        return {"status": row["status"], "loads": len(counts)}
    finally:
        model._verify_fold_table = original


def test_real_spawn_reuses_input_for_twelve_tasks_and_revalidates_next_spawn(tmp_path):
    _prepare_split(tmp_path)
    tasks = tasks_for(tmp_path, metadata_for(tmp_path))
    kwargs = dict(worker_ref=f"{__name__}:_spawn_session_probe",
        capacity=_capacity(requested=1, task_count=12), max_memory_bytes=8 * 1024**3,
        max_temp_bytes=1024**2, output_root=tmp_path / "output")
    for _ in range(2):
        rows = parallel.run_fit_tasks(tasks, **kwargs)
        assert rows == [{"status": "fitted", "loads": 1}] * 12


def test_temp_scans_are_sampled_but_task_completion_forces_check(tmp_path, monkeypatch):
    clock = [0.]
    scans, observations = [], []
    original_directory = parallel._directory_bytes

    def measure(root):
        scans.append(clock[0])
        return original_directory(root)

    class Connection:
        pending = None
        polls = 0
        stopped = False

        def send(self, task):
            self.pending = task
            self.stopped = task is None
            self.polls = 0

        def poll(self):
            self.polls += 1
            return self.polls >= 20

        def recv(self):
            Path(tmp_path / "output").mkdir(exist_ok=True)
            (tmp_path / "output/final.bin").write_bytes(b"x" * 32)
            return "ok", "done", 1

        def close(self):
            pass

    connection = Connection()
    class Process:
        pid = __import__("os").getpid()
        exitcode = 0
        def start(self): pass
        def is_alive(self): return not connection.stopped

    monkeypatch.setattr(parallel.mp, "get_context", lambda _: SimpleNamespace(
        Pipe=lambda: (connection, Connection()), Process=lambda **kwargs: Process()))
    monkeypatch.setattr(parallel.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(parallel.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    monkeypatch.setattr(parallel, "_observe_workers", lambda *args: observations.append(clock[0]) or [])
    monkeypatch.setattr(parallel, "_stop_workers", lambda *args: None)
    monkeypatch.setattr(parallel, "_directory_bytes", measure)
    kwargs = dict(worker_ref="unused:unused", capacity=_capacity(requested=1), max_memory_bytes=8 * 1024**3,
                  max_temp_bytes=64, output_root=tmp_path / "output", execution_report_path=tmp_path / "sampling.json")
    assert parallel.run_fit_tasks([{}], **kwargs) == ["done"]
    assert len(scans) < len(observations) / 2
    assert scans[-1] == scans[-2] == clock[0]
    assert (tmp_path / "output/final.bin").stat().st_size == 32
    report = json.loads((tmp_path / "sampling.json").read_text())
    assert report["temp_samples"] == len(scans)
    assert report["peak_temp_bytes"] == 32


def test_completion_temp_limit_is_enforced_between_periodic_samples(tmp_path, monkeypatch):
    monkeypatch.setattr(parallel, "_TEMP_SAMPLE_SECONDS", 3600.)
    with pytest.raises(ValueError, match="temp"):
        _run_probe(tmp_path, [{"temp": 2048, "delay": 0}], capacity=_capacity(requested=1), max_temp_bytes=1024)
    report = json.loads((tmp_path / "report.json").read_text())
    assert report["peak_temp_bytes"] >= 2048
    assert report["status"] == "failed"
    _require_workers_exited(report)


def test_metadata_content_is_read_each_task_but_same_object_reaches_fit(tmp_path, monkeypatch):
    _prepare_split(tmp_path)
    metadata = metadata_for(tmp_path)
    task = tasks_for(tmp_path, metadata, 1)[0]
    reader = model._fold_reader((tmp_path/'split').resolve(), metadata, model.PandasFrameBudget(128*1024**2))
    session = {'fold_reader':reader}
    reads = []
    original = model._read_artifact_metadata
    def read(*args, **kwargs):
        result = original(*args, **kwargs)
        reads.append(id(result))
        assert result is not metadata
        return result
    def fit(**kwargs):
        assert kwargs['metadata'] is metadata
        return {}
    monkeypatch.setattr(model,'_read_artifact_metadata',read)
    monkeypatch.setattr(model,'_fit_candidate_fold',fit)
    for _ in range(3):
        model._execute_spawn_fit({**task,'_worker_session_inputs':session})
    assert len(reads) == 3
    assert session['model_fit']['metadata'] is metadata
    assert session['fold_reader'].metadata is metadata


def test_candidate_caller_does_not_retain_owned_wide_inputs(tmp_path, monkeypatch):
    import inspect
    _prepare_split(tmp_path)
    metadata = metadata_for(tmp_path)
    task = tasks_for(tmp_path, metadata, 1)[0]
    def fit(train, valid, **kwargs):
        caller = inspect.currentframe().f_back
        assert 'train' not in caller.f_locals and 'valid' not in caller.f_locals
        assert train is None and valid is None
        source, train_positions, valid_positions = kwargs['_fit_input']
        assert len(train_positions) and len(valid_positions) and not source.empty
        return {}
    monkeypatch.setattr(model, 'fit_bundle', fit)
    model._execute_spawn_fit({**task, '_worker_session_inputs':{}})
