"""候选×fold 的真实 spawn、资源边界与无数据库等价验收。"""
from __future__ import annotations

import json
import os
from pathlib import Path
import time

import pytest


pytestmark = pytest.mark.integration


def _task_probe(task):
    import multiprocessing
    import numpy as np
    from threadpoolctl import threadpool_info

    root = Path(task["root"])
    root.mkdir(parents=True, exist_ok=True)
    (root / f"started-{task['index']}").write_text(str(os.getpid()), encoding="utf-8")
    started = time.monotonic()
    if task.get("error"):
        raise KeyError("明确任务失败")
    if task.get("crash"):
        os._exit(17)
    if task.get("db"):
        import duckdb
        duckdb.connect(":memory:")
    allocation = bytearray(task.get("allocate", 0))
    if allocation:
        allocation[0] = 1
    if task.get("descendant") or task.get("orphan"):
        import subprocess
        import sys
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        (root / "descendant-pid").write_text(str(child.pid), encoding="utf-8")
    if task.get("orphan"):
        until = time.monotonic() + 15
        while not (root / "observed-descendant").exists():
            if time.monotonic() > until:
                raise TimeoutError("父进程没有观察到后代")
            time.sleep(0.01)
        os._exit(17)
    if task.get("temp"):
        (root / "large.bin").write_bytes(b"x" * task["temp"])
    time.sleep(task.get("delay", 0.1))
    value = float(np.dot(np.arange(5), np.arange(5))) + task["index"]
    return {"index": task["index"], "pid": os.getpid(), "started": started,
            "finished": time.monotonic(), "value": value,
            "start_method": multiprocessing.get_start_method(),
            "threadpools": threadpool_info()}


def _stub_fit(train, valid, *, candidate, feature_columns, output_root, bundle_path,
              root_seed, fit_scope_ref, sequence_context=None, _fit_input=None):
    import pandas as pd
    from research_pipeline.research.modeling import CandidateFitRejected

    if _fit_input is not None:
        assert train is None and valid is None
        source, train_positions, valid_positions = _fit_input
        train, valid = source.iloc[train_positions], source.iloc[valid_positions]
    assert not train.empty and not valid.empty
    assert set(train.sample_id).isdisjoint(valid.sample_id)
    alpha = candidate["model"]["kwargs"]["alpha"]
    if alpha == 99:
        raise CandidateFitRejected("测试声明样本不足", reason_code="insufficient_training_samples")
    if alpha == 98:
        raise KeyError("测试未知拟合错误")
    root = Path(output_root)
    bundle = root / bundle_path
    bundle.mkdir(parents=True)
    (bundle / "model.json").write_text(json.dumps({"seed": root_seed, "train": train.sample_id.tolist(),
        "validation": valid.sample_id.tolist(), "scope": fit_scope_ref}), encoding="utf-8")
    (bundle / "config.json").write_text('{"training_curve":[]}', encoding="utf-8")
    return {"model_path": f"{bundle_path}/model.json", "config_path": f"{bundle_path}/config.json",
            "bundle_path": bundle_path, "fit_scope_ref": fit_scope_ref,
            "fit_time": pd.to_datetime(valid.decision_time, utc=True).min().isoformat(),
            "model_class": "LinearModel", "target_kind": "regression",
            "feature_columns_json": json.dumps(list(feature_columns))}


def _spawn_stub_fit(task):
    import research_pipeline.runtime.walk_forward_model_execution as model
    model.fit_bundle = _stub_fit
    started = time.monotonic()
    time.sleep(0.25)
    result = model._execute_spawn_fit(task)
    Path(task["output_root"]).parent.joinpath(
        f"{Path(task['output_root']).name}-fold-{task['candidate_index']}-{task['fold_index']}.json"
    ).write_text(json.dumps({"start": started, "end": time.monotonic(), "pid": os.getpid()}))
    return result


@pytest.fixture(autouse=True)
def _deny_database(monkeypatch):
    import duckdb
    import sqlite3

    def denied(*args, **kwargs):
        raise AssertionError("模型并行验收禁止连接数据库")

    for name in ("connect", "default_connection", "sql", "query", "execute", "executemany"):
        monkeypatch.setattr(duckdb, name, denied)
    monkeypatch.setattr(sqlite3, "connect", denied)
    monkeypatch.setattr(sqlite3.dbapi2, "connect", denied)


def _capacity(**updates):
    from research_pipeline.runtime.model_fit_parallel import fit_parallel_capacity
    values = dict(requested=2, cpu_slots=2, thread_count=1, task_count=4,
                  max_memory_bytes=8 * 1024**3, parent_input_bytes=1024,
                  child_working_bytes=1024**2, process_slots=6)
    values.update(updates)
    return fit_parallel_capacity(**values)


def _run_probe(tmp_path, tasks, **updates):
    from research_pipeline.runtime.model_fit_parallel import run_fit_tasks
    kwargs = dict(worker_ref=f"{__name__}:_task_probe", capacity=_capacity(task_count=len(tasks)),
                  max_memory_bytes=8 * 1024**3, max_temp_bytes=1024**2,
                  output_root=tmp_path / "output", deadline_monotonic=time.monotonic() + 45,
                  execution_report_path=tmp_path / "report.json")
    kwargs.update(updates)
    return run_fit_tasks([{"root": str(tmp_path / "output"), "index": i, **task}
                          for i, task in enumerate(tasks)], **kwargs)


def _require_workers_exited(report):
    import psutil
    assert all(not psutil.pid_exists(pid) for pid in report["worker_pids"])


def test_spawn_overlaps_preserves_order_and_limits_threads(tmp_path, monkeypatch):
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "7")
    values = _run_probe(tmp_path, [{"delay": 0.6}, {"delay": 0.6}, {}, {}])
    assert [row["index"] for row in values] == list(range(4))
    assert {row["pid"] for row in values}.isdisjoint({os.getpid()})
    assert len({row["pid"] for row in values}) == 2
    assert max(values[0]["started"], values[1]["started"]) < min(values[0]["finished"], values[1]["finished"])
    assert all(row["start_method"] == "spawn" for row in values)
    assert all(row["threadpools"] and all(pool["num_threads"] == 1 for pool in row["threadpools"]) for row in values)
    assert os.environ["OPENBLAS_NUM_THREADS"] == "7"
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert report["peak_inflight"] == 2
    assert report["started_tasks"] == report["completed_tasks"] == 4
    assert report["peak_total_rss_bytes"] >= report["peak_child_rss_bytes"] > 0
    assert report["peak_processes"] <= 6
    _require_workers_exited(report)


@pytest.mark.parametrize("updates,reason", [
    ({"cpu_slots": 1}, "cpu"), ({"process_slots": 0}, "process_slots"),
    ({"max_memory_bytes": 0}, "memory"),
])
def test_capacity_reduces_with_parent_rss_and_reserves(updates, reason):
    import psutil
    updates = dict(updates)
    base = _capacity()
    if reason == "process_slots":
        updates["process_slots"] = base["wrapper_slots"] + base["tracker_slots"] + base["worker_process_slots"]
    if reason == "memory":
        updates["max_memory_bytes"] = psutil.Process().memory_info().rss + int(base["child_estimated_bytes"] * 1.5)
    report = _capacity(**updates)
    assert report["actual_workers"] == 1
    assert reason in report["reduced_by"]
    assert report["parent_reserved_bytes"] >= report["parent_input_bytes"]
    assert abs(report["parent_rss_bytes"] - psutil.Process().memory_info().rss) < 16 * 1024**2
    assert report["planned_memory_bytes"] <= updates.get("max_memory_bytes", 8 * 1024**3)


@pytest.mark.parametrize("updates", [{"max_memory_bytes": 1}, {"process_slots": 1}, {"cpu_slots": 1, "thread_count": 2}])
def test_capacity_rejects_single_task_that_cannot_fit(updates):
    with pytest.raises(ValueError, match="单任务"):
        _capacity(**updates)


@pytest.mark.parametrize("failure", ["error", "crash", "db"])
def test_failed_spawn_stops_submission_and_joins_workers(tmp_path, failure):
    expected = KeyError if failure == "error" else RuntimeError
    with pytest.raises(expected):
        _run_probe(tmp_path, [{failure: True}, {"delay": 3}, {}, {}])
    report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert report["status"] == "failed"
    assert report["started_tasks"] == 2
    assert not (tmp_path / "output" / "started-2").exists()
    _require_workers_exited(report)


def test_deadline_before_spawn_leaves_no_output(tmp_path):
    with pytest.raises(TimeoutError):
        _run_probe(tmp_path, [{}, {}], deadline_monotonic=time.monotonic() - 1)
    assert not (tmp_path / "output").exists()
    assert json.loads((tmp_path / "report.json").read_text())["worker_pids"] == []


def test_running_deadline_terminates_workers(tmp_path):
    with pytest.raises(TimeoutError):
        _run_probe(tmp_path, [{"delay": 30}, {"delay": 30}], deadline_monotonic=time.monotonic() + 3)
    _require_workers_exited(json.loads((tmp_path / "report.json").read_text()))


def test_temp_budget_failure_terminates_workers(tmp_path):
    with pytest.raises(ValueError, match="temp"):
        _run_probe(tmp_path, [{"temp": 2048, "delay": 3}, {"delay": 3}], max_temp_bytes=1024)
    _require_workers_exited(json.loads((tmp_path / "report.json").read_text()))


def test_actual_parent_memory_is_enforced_before_spawn(tmp_path):
    with pytest.raises(MemoryError):
        _run_probe(tmp_path, [{}, {}], max_memory_bytes=1)
    assert not (tmp_path / "output").exists()


def _prepare_split(root, candidate_alphas=(0.1, 10.0)):
    import pandas as pd
    from research_pipeline.platform import canonical_json
    from research_pipeline.research.validation import build_walk_forward
    import research_pipeline.runtime.walk_forward_model_execution as model
    from test_qlib_model_integration import synthetic_samples, candidate, _parameters

    samples, _ = synthetic_samples()
    sessions = tuple(sorted(pd.to_datetime(samples.observation_session).dt.date.unique()))
    development = samples.iloc[:590].copy()
    split = build_walk_forward(development.rename(columns={"label_start_time": "label_start", "label_end_time": "label_end"}),
        calendar=sessions[:59], train_sessions=30, validation_sessions=10, test_sessions=8,
        step_sessions=8, embargo_sessions=0, expanding=True)
    assert len(split.folds) == 2
    model._write_artifact(root / "split", {"samples": development, "split_audit": split.audit},
        status="model_split_succeeded", extra={"split_manifest": model._split_payload(split),
        "feature_columns": ["x1", "x2"], "holdout_start": str(sessions[60]) + "T00:00:00Z",
        "semantics_hash": "2" * 64, "validation_sessions": 10, "horizon_sessions": 1})
    parameters = _parameters()
    parameters["candidate_jsons"] = [canonical_json(candidate(alpha=alpha)) for alpha in candidate_alphas]
    return split, parameters


def _install_stub(monkeypatch):
    import research_pipeline.runtime.model_fit_parallel as parallel
    import research_pipeline.runtime.walk_forward_model_execution as model
    monkeypatch.setattr(model, "fit_bundle", _stub_fit)
    monkeypatch.setattr(model, "model_dependency_preflight", lambda *a, **k: {"preflight_hash": "a" * 64, "thread_count": 1})
    original = parallel.run_fit_tasks

    def run(*args, **kwargs):
        kwargs["worker_ref"] = f"{__name__}:_spawn_stub_fit"
        return original(*args, **kwargs)

    monkeypatch.setattr(parallel, "run_fit_tasks", run)


def _fit(root, parameters, workers, name, *, process_slots=6):
    from research_pipeline.runtime.walk_forward_model_execution import execute_model_fit_artifact
    return execute_model_fit_artifact(split_root=root / "split", parameters=parameters,
        output_root=root / name, root_seed=7, max_memory_bytes=8 * 1024**3,
        parallel_workers=workers, cpu_slots=2, process_slots=process_slots, max_temp_bytes=1024**3,
        deadline_monotonic=time.monotonic() + 120, execution_report_path=root / f"{name}-execution.json")


@pytest.mark.parametrize("alphas", [(0.1, 10.0), (0.1, 99)])
def test_stub_model_artifacts_and_rejection_ledger_match_serial(tmp_path, monkeypatch, alphas):
    import pandas as pd
    _install_stub(monkeypatch)
    split, parameters = _prepare_split(tmp_path, alphas)
    serial = _fit(tmp_path, parameters, 1, "serial")
    parallel = _fit(tmp_path, parameters, 2, "parallel")
    assert serial == parallel
    assert serial["search_manifest"]["max_parallel"] == 2
    for table in ("models", "fit_audit", "trial_events", "learning_curves"):
        pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial" / table),
                                      pd.read_parquet(tmp_path / "parallel" / table))
    report = json.loads((tmp_path / "parallel-execution.json").read_text())
    assert report["actual_workers"] == 2 and report["task_count"] == 2 * len(split.folds)
    assert not (tmp_path / "parallel" / "model-fit-execution.json").exists()
    if 99 in alphas:
        events = pd.read_parquet(tmp_path / "parallel" / "trial_events")
        failed = events.loc[events.action == "failed"]
        assert len(failed) == 1 and failed.iloc[0].reason_code == "insufficient_training_samples"


def test_unknown_fit_error_never_publishes_success_artifact(tmp_path, monkeypatch):
    _install_stub(monkeypatch)
    _, parameters = _prepare_split(tmp_path, (98, 10))
    with pytest.raises(KeyError, match="未知拟合"):
        _fit(tmp_path, parameters, 2, "parallel")
    assert not (tmp_path / "parallel" / "artifact-metadata.json").exists()
    _require_workers_exited(json.loads((tmp_path / "parallel-execution.json").read_text()))


def test_real_linear_model_predictions_fit_scope_and_ledger_equal(tmp_path):
    import pandas as pd
    import research_pipeline.runtime.walk_forward_model_execution as model
    _, parameters = _prepare_split(tmp_path)
    serial = _fit(tmp_path, parameters, 1, "serial")
    parallel = _fit(tmp_path, parameters, 2, "parallel")
    assert serial == parallel
    for table in ("fit_audit", "trial_events", "models"):
        pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial" / table),
                                      pd.read_parquet(tmp_path / "parallel" / table))
    for name in ("serial", "parallel"):
        model.execute_model_predict_artifact(split_root=tmp_path / "split", model_root=tmp_path / name,
            output_root=tmp_path / f"{name}-predictions", max_memory_bytes=8 * 1024**3)
    pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial-predictions" / "validation_predictions"),
                                  pd.read_parquet(tmp_path / "parallel-predictions" / "validation_predictions"))
    report = json.loads((tmp_path / "parallel-execution.json").read_text())
    assert report["actual_workers"] == 2
    assert report["peak_processes"] <= 6
    assert not list(tmp_path.rglob("*.db")) and not list(tmp_path.rglob("*.sqlite"))
    _require_workers_exited(report)


def test_live_memory_limit_terminates_allocating_worker(tmp_path):
    import psutil
    capacity = _capacity(requested=1)
    with pytest.raises(MemoryError):
        _run_probe(tmp_path, [{"allocate": 256 * 1024**2, "delay": 20}], capacity=capacity,
                   max_memory_bytes=psutil.Process().memory_info().rss + 160 * 1024**2)
    _require_workers_exited(json.loads((tmp_path / "report.json").read_text()))


def test_live_process_limit_terminates_worker_descendants(tmp_path):
    import psutil
    capacity = _capacity(requested=1)
    capacity["process_slots"] = capacity["wrapper_slots"] + capacity["worker_process_slots"] + capacity["tracker_slots"]
    with pytest.raises(ValueError, match="进程槽"):
        _run_probe(tmp_path, [{"descendant": True, "delay": 20}], capacity=capacity)
    child_pid = int((tmp_path / "output" / "descendant-pid").read_text())
    assert not psutil.pid_exists(child_pid)
    _require_workers_exited(json.loads((tmp_path / "report.json").read_text()))


def test_final_artifact_tables_are_included_in_temp_budget(tmp_path, monkeypatch):
    import research_pipeline.runtime.walk_forward_model_execution as model
    _install_stub(monkeypatch)
    _, parameters = _prepare_split(tmp_path)
    _fit(tmp_path, parameters, 1, "reference")
    bundle_bytes = sum(path.stat().st_size for path in (tmp_path / "reference" / "bundles").rglob("*") if path.is_file())
    with pytest.raises(ValueError, match="工件总量.*temp"):
        model.execute_model_fit_artifact(split_root=tmp_path / "split", parameters=parameters,
            output_root=tmp_path / "limited", root_seed=7, max_memory_bytes=8 * 1024**3,
            parallel_workers=2, cpu_slots=2, process_slots=6, max_temp_bytes=bundle_bytes + 1,
            deadline_monotonic=time.monotonic() + 60)
    assert not (tmp_path / "limited" / "artifact-metadata.json").exists()


def test_real_lgb_file_recorder_predictions_and_metrics_equal(tmp_path):
    import pandas as pd
    from research_pipeline.platform import canonical_json
    from test_qlib_model_integration import candidate
    import research_pipeline.runtime.walk_forward_model_execution as model
    _, parameters = _prepare_split(tmp_path)
    candidates = [candidate("LGBModel", alpha=1), candidate("LGBModel", alpha=2)]
    candidates[1]["model"]["kwargs"]["num_leaves"] = 7
    parameters["candidate_jsons"] = [canonical_json(item) for item in candidates]
    _fit(tmp_path, parameters, 1, "serial")
    _fit(tmp_path, parameters, 2, "parallel", process_slots=10)
    _fit(tmp_path, parameters, 2, "limited", process_slots=6)
    limited = json.loads((tmp_path / "limited-execution.json").read_text())
    assert limited["actual_workers"] == 1 and "process_slots" in limited["reduced_by"]
    assert limited["peak_processes"] <= 6
    _require_workers_exited(limited)
    for table in ("models", "fit_audit", "trial_events", "learning_curves"):
        pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial" / table),
                                      pd.read_parquet(tmp_path / "parallel" / table))
    for name in ("serial", "parallel"):
        model.execute_model_predict_artifact(split_root=tmp_path / "split", model_root=tmp_path / name,
            output_root=tmp_path / f"{name}-predictions", max_memory_bytes=8 * 1024**3)
        model.execute_model_fold_metrics_artifact(prediction_root=tmp_path / f"{name}-predictions",
            model_root=tmp_path / name, parameters=parameters,
            output_root=tmp_path / f"{name}-metrics", max_memory_bytes=8 * 1024**3)
    pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial-predictions" / "validation_predictions"),
                                  pd.read_parquet(tmp_path / "parallel-predictions" / "validation_predictions"))
    for table in ("fold_metrics", "candidate_metrics", "trial_events"):
        pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial-metrics" / table),
                                      pd.read_parquet(tmp_path / "parallel-metrics" / table))
    models = pd.read_parquet(tmp_path / "parallel" / "models")
    for relative in models.config_path:
        config = json.loads((tmp_path / "parallel" / relative).read_text())
        assert config["thread_count"] == 1 and config["effective_model_kwargs"]["num_threads"] == 1
    for table in ("models", "fit_audit", "trial_events", "learning_curves"):
        pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial" / table),
                                      pd.read_parquet(tmp_path / "limited" / table))
    assert list((tmp_path / "parallel").rglob("meta.yaml"))
    assert not list(tmp_path.rglob("*.db")) and not list(tmp_path.rglob("*.sqlite"))
    report = json.loads((tmp_path / "parallel-execution.json").read_text())
    assert report["actual_workers"] == 2
    _require_workers_exited(report)


def test_recorder_auxiliary_processes_reduce_capacity():
    base = _capacity()
    one_tree = base["worker_process_slots"] + 2
    fixed = base["wrapper_slots"] + base["tracker_slots"]
    limited = _capacity(process_slots=fixed + one_tree, child_aux_process_slots=2)
    assert limited["actual_workers"] == 1
    assert limited["child_tree_slots"] == one_tree
    assert limited["child_aux_process_slots"] == 2
    assert "process_slots" in limited["reduced_by"]
    assert _capacity(process_slots=fixed + 2 * one_tree,
                     child_aux_process_slots=2)["actual_workers"] == 2


def test_single_candidate_folds_overlap_without_extra_trials(tmp_path, monkeypatch):
    import pandas as pd
    _install_stub(monkeypatch)
    _, parameters = _prepare_split(tmp_path, (0.1,))
    serial = _fit(tmp_path, parameters, 1, "serial")
    parallel = _fit(tmp_path, parameters, 2, "parallel")
    assert serial == parallel
    assert parallel["search_manifest"]["max_parallel"] == 1
    for table in ("models", "fit_audit", "trial_events", "learning_curves"):
        pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / "serial" / table),
                                      pd.read_parquet(tmp_path / "parallel" / table))
    traces = [json.loads(path.read_text()) for path in tmp_path.glob("parallel-fold-*.json")]
    assert len(traces) == 2 and len({row["pid"] for row in traces}) == 2
    assert max(row["start"] for row in traces) < min(row["end"] for row in traces)
    report = json.loads((tmp_path / "parallel-execution.json").read_text())
    assert report["actual_workers"] == report["task_count"] == 2


@pytest.mark.parametrize("fd,pid,expected", [(None, None, 1), (7, 1234, 1), (7, None, 0)])
def test_posix_tracker_only_charged_to_its_owner(monkeypatch, fd, pid, expected):
    from multiprocessing import resource_tracker
    from types import SimpleNamespace
    import research_pipeline.runtime.model_fit_parallel as parallel
    monkeypatch.setattr(parallel, "os", SimpleNamespace(name="posix"))
    monkeypatch.setattr(resource_tracker, "_resource_tracker", SimpleNamespace(_fd=fd, _pid=pid))
    report = _capacity(process_slots=3)
    assert report["tracker_slots"] == expected
    assert report["actual_workers"] == (1 if expected else 2)


def test_crashed_worker_observed_descendant_is_reaped(tmp_path, monkeypatch):
    import psutil
    import research_pipeline.runtime.model_fit_parallel as parallel
    original = parallel._observe_workers
    seen = []
    def observe(workers, observed):
        processes = original(workers, observed)
        pid_file = tmp_path / "output" / "descendant-pid"
        if pid_file.exists():
            child_pid = int(pid_file.read_text())
            if any(process.pid == child_pid for process in processes):
                seen.extend(processes)
                (tmp_path / "output" / "observed-descendant").touch()
        return processes
    monkeypatch.setattr(parallel, "_observe_workers", observe)
    try:
        with pytest.raises(RuntimeError, match="未返回|意外退出"):
            _run_probe(tmp_path, [{"orphan": True}], capacity=_capacity(requested=1))
        child_pid = int((tmp_path / "output" / "descendant-pid").read_text())
        assert not psutil.pid_exists(child_pid)
        _require_workers_exited(json.loads((tmp_path / "report.json").read_text()))
    finally:
        for process in seen:
            if process.is_running():
                process.kill()
        psutil.wait_procs(seen, timeout=3)


def test_cleanup_does_not_signal_reused_process_identity():
    from types import SimpleNamespace
    from research_pipeline.runtime.model_fit_parallel import _stop_workers
    def wrong_process():
        raise AssertionError("不能向复用 PID 的进程发信号")
    stale = SimpleNamespace(is_running=lambda: False, terminate=wrong_process, kill=wrong_process)
    observed = {(12345, 1.0): stale}
    _stop_workers([], observed)
    assert not observed
