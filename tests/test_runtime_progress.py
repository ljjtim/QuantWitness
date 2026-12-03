"""真实运行进度的文件与合成回归，不访问数据库。"""

from dataclasses import replace
from datetime import datetime, timedelta
import json

import pytest

from research_pipeline.runtime.liveness import RuntimeLiveness, read_runtime_liveness
from research_pipeline.runtime.progress import ProgressCounter, project_progress


def test_counter_uses_completions_and_empirical_eta(monkeypatch):
    from research_pipeline.runtime import progress as module
    clock = [0.0]
    monkeypatch.setattr(module.time, "monotonic", lambda: clock[0])
    counter = ProgressCounter("causal_batches", 5)
    assert counter.snapshot(estimate=True)["eta_seconds"] is None
    clock[0] = 10
    counter.advance(1)
    assert counter.snapshot(estimate=True)["eta_seconds"] is None
    clock[0] = 30
    counter.advance(2)
    value = counter.snapshot(estimate=True)
    assert value["eta_seconds"] == [30.0, 60.0]
    assert value["throughput_per_second"] == pytest.approx(2 / 30, abs=1e-6)
    last = value["last_progress_at"]
    clock[0] = 35
    counter.advance(2)
    assert counter.snapshot(estimate=True)["last_progress_at"] == last
    assert counter.snapshot(estimate=True)["eta_seconds"] == [25.0, 55.0]
    clock[0] = 51
    assert counter.snapshot(estimate=True)["eta_seconds"] is None
    with pytest.raises(ValueError):
        counter.advance(1)
    with pytest.raises(ValueError):
        counter.advance(6)


def test_heartbeat_does_not_advance_work_and_node_change_clears_work(tmp_path):
    owner = RuntimeLiveness(tmp_path, run_id="run", phase="executing", interval_seconds=60).start()
    try:
        owner.start_dag_progress(2)
        owner.start_work_progress(3)
        owner.complete_work_batch(1)
        first = read_runtime_liveness(tmp_path)["progress"]
        owner.update("executing")
        second = read_runtime_liveness(tmp_path)["progress"]
        assert second["work"]["completed"] == 1
        assert second["work"]["last_progress_at"] == first["work"]["last_progress_at"]
        assert second["dag"]["last_progress_at"] is None
        owner.complete_dag_nodes(1)
        owner.set_node(node_id="next", attempt_id="next-1", requested_resources={})
        third = read_runtime_liveness(tmp_path)["progress"]
        assert third["dag"]["completed"] == 1
        assert third["work"] is None
        assert third["last_progress_at"] == third["dag"]["last_progress_at"]
    finally:
        owner.stop()


def test_projection_distinguishes_unknown_stalled_waiting_and_inactive():
    counter = ProgressCounter("causal_batches", 3)
    progress = {"stage": "causal_batches", "dag": None, "work": counter.snapshot()}
    assert project_progress(progress, phase="executing", process_alive=True)["status"] == "unknown"
    counter.advance(1)
    counter.advance(2)
    progress["work"] = counter.snapshot(estimate=True)
    last = datetime.fromisoformat(progress["work"]["last_progress_at"])
    active = project_progress(progress, phase="executing", process_alive=True, now=last)
    assert active["status"] == "advancing"
    stalled = project_progress(progress, phase="executing", process_alive=True, now=last + timedelta(seconds=61))
    assert stalled["status"] == "stalled"
    assert stalled["work"]["eta_seconds"] is None
    assert project_progress(progress, phase="waiting_for_resources", process_alive=True)["status"] == "waiting"
    assert project_progress(progress, phase="executing", process_alive=False)["status"] == "inactive"
    counter.advance(3)
    progress["work"] = counter.snapshot()
    assert project_progress(progress, phase="executing", process_alive=True)["status"] == "completed"
    assert project_progress(None, phase="executing", process_alive=True) is None


def test_inspect_exposes_counters_with_independent_process_health(tmp_path):
    from research_pipeline.application.runtime_lifecycle import _liveness_projection
    owner = RuntimeLiveness(tmp_path, run_id="run", phase="executing", interval_seconds=60).start()
    try:
        owner.start_dag_progress(3)
        owner.complete_dag_nodes(1)
        owner.start_work_progress(4)
        owner.complete_work_batch(1)
        value = _liveness_projection(read_runtime_liveness(tmp_path))
        assert value["health"] == "healthy"
        assert value["progress"]["stage"] == "causal_batches"
        assert value["progress"]["dag"]["completed"] == 1
        assert value["progress"]["work"]["total"] == 4
        assert value["progress"]["status"] == "advancing"
        assert value["progress"]["work"]["eta_seconds"] is None
    finally:
        owner.stop()


def test_dag_counts_only_committed_nodes_and_reused_checkpoints(tmp_path):
    from test_runtime_remediation_integration import _arguments
    from test_runtime_operator_dag import _service, _execute_with_actions
    from research_pipeline.runtime import RuntimeWorkerError
    service = _service()
    arguments = _arguments(tmp_path)
    actions = arguments.pop("actions")
    observed = []

    def capture(action):
        def run(context):
            observed.append(read_runtime_liveness(tmp_path)["progress"]["dag"]["completed"])
            return action(context)
        return run

    def failure(context):
        raise RuntimeError("模拟最后一个节点失败")

    failing = {**actions, "right_consumer": failure}
    with pytest.raises(RuntimeWorkerError):
        _execute_with_actions(service, actions=failing, **arguments)
    partial = read_runtime_liveness(tmp_path)["progress"]["dag"]
    assert partial["completed"] == 2
    assert partial["total"] == 3
    result = _execute_with_actions(service, actions={key: capture(action) for key, action in actions.items()},
                                   resume=True, retry_node_id="right_consumer", **arguments)
    assert observed == [2]
    assert read_runtime_liveness(tmp_path)["progress"]["dag"]["completed"] == 3
    assert set(result["reused_nodes"]) == {"producer", "left_consumer"}
    assert "progress" not in json.dumps(result)
    assert "progress" not in (tmp_path / "operator-dag-run.json").read_text(encoding="utf-8")


@pytest.mark.parametrize("split", ["whole", "same_window", "different_window"])
def test_batch_total_matches_real_iterator(split):
    from test_project_operator_causal_outputs import _plan
    from research_pipeline.runtime.project_causal_execution import _work_batch_count
    plan = _plan(key_count=16386)
    item = plan.work_items[0]
    if split != "whole":
        second = replace(item, key_rows=item.key_rows[1:])
        if split == "different_window":
            second = replace(second, source_partitions={"bars": ("2026-02",)})
        plan = replace(plan, work_items=(replace(item, key_rows=item.key_rows[:1]), second))
    expected = 4 if split == "different_window" else 3
    assert _work_batch_count(plan, 8192) == sum(1 for _ in plan.iter_work_items(8192)) == expected


@pytest.mark.parametrize("fail_second", [False, True])
def test_real_causal_worker_reports_only_attached_batches(tmp_path, monkeypatch, fail_second):
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    from test_project_causal_service import test_runtime_causal_node_uses_real_snapshot_and_bounded_key_batches
    import test_project_causal_service as service_tests
    monkeypatch.setattr(service_tests, "BUDGET", replace(service_tests.BUDGET, memory_bytes=3 * 1024**3))
    owner = RuntimeLiveness(tmp_path / "owner", run_id="run", phase="executing", interval_seconds=60).start()
    original = ProjectNodeRunner.execute_project_node
    observed = []
    complete = owner.complete_work_batch

    def capture(completed):
        complete(completed)
        observed.append(read_runtime_liveness(tmp_path / "owner")["progress"]["work"]["completed"])

    def execute(self, **kwargs):
        return original(self, progress=owner, **kwargs)

    monkeypatch.setattr(ProjectNodeRunner, "execute_project_node", execute)
    monkeypatch.setattr(owner, "complete_work_batch", capture)
    if fail_second:
        from research_pipeline.runtime import project_causal_execution
        worker = project_causal_execution.execute_project_worker_attempt
        calls = []

        def fail(**kwargs):
            calls.append(kwargs)
            if len(calls) == 2:
                raise RuntimeError("模拟第二批失败")
            return worker(**kwargs)

        monkeypatch.setattr(project_causal_execution, "execute_project_worker_attempt", fail)
    try:
        if fail_second:
            with pytest.raises(RuntimeError, match="模拟第二批失败"):
                test_runtime_causal_node_uses_real_snapshot_and_bounded_key_batches(
                    tmp_path / "case", "feature", False, "ok", monkeypatch)
        else:
            test_runtime_causal_node_uses_real_snapshot_and_bounded_key_batches(
                tmp_path / "case", "feature", False, "ok", monkeypatch)
        assert observed == ([1] if fail_second else [1, 2])
        value = read_runtime_liveness(tmp_path / "owner")["progress"]
        assert value["work"]["total"] == 2
        assert value["stage"] == ("causal_batches" if fail_second else "causal_assembly")
    finally:
        owner.stop()
