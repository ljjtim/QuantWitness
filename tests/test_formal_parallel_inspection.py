from __future__ import annotations

from argparse import Namespace
import json

import pytest

from research_pipeline.application import research_run, runtime_lifecycle
from research_pipeline.runtime import EventStore
from research_pipeline.runtime.diagnostics import write_finalize_status
from test_formal_parallel_parameters import _write_invocation
from test_formal_parallel_parameters import forbid_database_connections as forbid_database_connections
from test_runtime_recovery_diagnostics import _append_run_prefix, _dag


def _started_record(root, status):
    dag = _dag()
    store = EventStore(root)
    _append_run_prefix(store)
    terminal = {"paused": "retryable_failed", "failed": "exhausted", "succeeded": "succeeded"}
    for node_status in ["pending", "ready", "running", *([terminal[status]] if status in terminal else [])]:
        store.append(
            "run-1", "node_status_changed", {"status": node_status},
            command_id=f"node:{node_status}", node_id="admission",
        )
    if status != "running":
        store.append(
            "run-1", "run_status_changed", {"status": status}, command_id=f"run:{status}",
        )
    (root / "operator-dag-run.json").write_text(
        json.dumps({"run_id": "run-1", "status": status, "dag": dag.to_dict()}),
        encoding="utf-8",
    )


def _files(root):
    return {
        str(path.relative_to(root)): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in root.rglob("*") if path.is_file()
    }


@pytest.mark.parametrize("mode,workers", [
    ("unknown", 1), ("partitioned_batch", 0), ("deterministic_serial", 2),
])
@pytest.mark.parametrize("status", ["not_started", "running", "paused", "failed", "succeeded"])
def test_inspect_unsupported_invocation_recommends_new_run_without_mutation(
    tmp_path, monkeypatch, mode, workers, status,
):
    invocation = _write_invocation(tmp_path, mode, workers)
    root = invocation.parent
    if status != "not_started":
        _started_record(root, status)

    def unexpected(*args, **kwargs):
        pytest.fail("不支持的并行调用不得读取计划或尝试恢复")

    monkeypatch.setattr(research_run, "load_operator_graph_research_plan", unexpected)
    monkeypatch.setattr(research_run, "_execute_operator_graph", unexpected)
    before = _files(root)
    inspected = runtime_lifecycle._execute(Namespace(command="inspect", run_root=root))
    assert inspected["recommended_action"] == "readmit-new-run"
    assert "重新 lint/admit 并新建 run" in inspected["recommendation_reason"]
    assert inspected["identity_issue"]["message"]
    assert inspected["next_command_argv"][3:] == ["package", "lint", "--help"]
    assert not {"resume", "retry-node", "rerun-from"}.intersection(inspected["next_command_argv"])
    assert _files(root) == before


@pytest.mark.parametrize("mode,workers", [("deterministic_serial", 1), ("bounded_parallel", 2), ("partitioned_batch", 2)])
def test_inspect_valid_not_started_still_recommends_resume(tmp_path, mode, workers):
    invocation = _write_invocation(tmp_path, mode, workers)
    before = _files(invocation.parent)
    inspected = runtime_lifecycle._execute(Namespace(command="inspect", run_root=invocation.parent))
    assert inspected["recommended_action"] == "resume"
    assert inspected["identity_issue"] is None
    assert _files(invocation.parent) == before


@pytest.mark.parametrize("finalize_status", ["succeeded", "failed"])
@pytest.mark.parametrize("mode", ["bounded_parallel", "unknown"])
def test_inspect_published_result_recommends_report(tmp_path, monkeypatch, finalize_status, mode):
    invocation = _write_invocation(tmp_path, mode, 2)
    root = invocation.parent
    _started_record(root, "succeeded")
    write_finalize_status(root, status="pending")
    write_finalize_status(
        root, status=finalize_status, result_id="result-1",
        result_directory=str(tmp_path / "results" / "a" / "b" / "result-1"),
        result_published=True,
        error={"error_code": "finalize_failed", "exception_type": "ValueError", "message": "发布后处理失败"} if finalize_status == "failed" else None,
    )

    def unexpected(*args, **kwargs):
        pytest.fail("不支持的并行调用不得读取计划或尝试恢复")

    if mode == "bounded_parallel":
        monkeypatch.setattr(research_run, "inspect_operator_graph", lambda root: {
            "dag": _dag(), "checkpoints": {"admission": {"status": "verified", "reusable": True}},
        })
    else:
        monkeypatch.setattr(research_run, "load_operator_graph_research_plan", unexpected)
    before = _files(root)
    inspected = runtime_lifecycle._execute(Namespace(command="inspect", run_root=root))
    assert inspected["recommended_action"] == "report"
    assert inspected["next_command_argv"][3:] == [
        "report", "--result", str(tmp_path / "results" / "a" / "b" / "result-1"),
        "--result-store", str(tmp_path / "results"),
        "--output", str(root / "report.md"), "--json",
    ]
    assert _files(root) == before
