"""已成功 Runtime 在 Result 发布前中断时的正式恢复验收。"""
import json
import os
from pathlib import Path
import pytest
from quantwitness_rdagent.contracts import FrozenRequest, write_json
from quantwitness_rdagent.worker import evaluate
from research_pipeline.application.runtime_lifecycle import _execute
from argparse import Namespace
from quantwitness_rdagent.feedback import acceptable


def test_runtime_success_pending_result_reuses_completed_nodes():
    request_path = os.environ.get("RD_FORMULA_WINDOWS_REQUEST")
    if not request_path:
        pytest.skip("设置 RD_FORMULA_WINDOWS_REQUEST 指向显式合成闭环请求")
    request = FrozenRequest.load(request_path)
    assert request.payload["development_scope"].get("synthetic") is True
    root = Path(request.payload["runtime_binding"]["windows_session_root"]).resolve()
    outcome = json.loads((root / "outcome.json").read_text(encoding="utf-8"))
    execution = Path(outcome["execution_ref"]).resolve()
    result = Path(outcome["result_ref"]).resolve()
    assert execution.is_relative_to(root) and result.is_relative_to(root)
    run = execution / "run"
    checkpoints = sorted((run / "checkpoints").rglob("*"))
    before = {str(p): [p.stat().st_mtime_ns, p.stat().st_size] for p in checkpoints if p.is_file()}
    backup = root / "result-finalize-recovery"
    backup.mkdir()
    result.rename(backup / "published-result")
    for path in (run / "result-ref.json", run / "result-finalize.json", execution / "report.md"):
        path.rename(backup / path.name)
    from research_pipeline.runtime.diagnostics import write_finalize_status
    write_finalize_status(run, status="pending")
    inspection = _execute(Namespace(command="inspect", run_root=str(run)))
    assert inspection["run_status"] == "succeeded"
    assert inspection["recommended_action"] == "resume"
    feedback = evaluate(request, outcome["candidate_id"])
    assert acceptable(feedback), feedback
    assert feedback["execution_ref"] == str(execution)
    assert feedback["result_ref"] == str(result)
    after = {str(p): [p.stat().st_mtime_ns, p.stat().st_size] for p in checkpoints if p.is_file()}
    assert before == after
    assert len(list(execution.parent.glob("*/execution.json"))) == 1
    inspection_after = _execute(Namespace(command="inspect", run_root=str(run)))
    assert inspection_after["recommended_action"] == "report"
    write_json(root / "finalize-acceptance.json", {'status': 'pass', 'runtime_before': inspection['run_status'], 'finalize_before': inspection['finalize'], 'recommended_action': inspection['recommended_action'], 'execution_ref': feedback['execution_ref'], 'result_ref': feedback['result_ref'], 'execution_count': 1, 'checkpoints_before': before, 'checkpoints_after': after, 'completed_nodes_unchanged': before == after, 'finalize_after': inspection_after['finalize']})


def _existing_synthetic_session():
    request_path = os.environ.get("RD_FORMULA_WINDOWS_REQUEST")
    if not request_path:
        pytest.skip("设置 RD_FORMULA_WINDOWS_REQUEST 指向显式合成闭环请求")
    request = FrozenRequest.load(request_path)
    assert request.payload["development_scope"].get("synthetic") is True
    root = Path(request.payload["runtime_binding"]["windows_session_root"]).resolve()
    outcome = json.loads((root / "outcome.json").read_text(encoding="utf-8"))
    execution = Path(outcome["execution_ref"]).resolve()
    assert execution.is_relative_to(root)
    return request, root, outcome, execution


def test_published_result_without_reference_continues_report():
    request, root, outcome, execution = _existing_synthetic_session()
    reference = execution / "run/result-ref.json"
    retained = root / "published-reference-recovery"
    retained.mkdir()
    reference.rename(retained / "result-ref.json")
    (execution / "report.md").rename(retained / "report.md")
    result = Path(outcome["result_ref"])
    files = [execution / "run/events.jsonl", *sorted(result.rglob("*")), *sorted((execution / "run/checkpoints").rglob("*"))]
    before = {str(p): [p.stat().st_mtime_ns, p.stat().st_size] for p in files if p.is_file()}
    inspection = _execute(Namespace(command="inspect", run_root=str(execution / "run")))
    assert inspection["recommended_action"] == "report"
    assert inspection["finalize"]["result_published"] is True
    feedback = evaluate(request, outcome["candidate_id"])
    assert acceptable(feedback), feedback
    after = {str(p): [p.stat().st_mtime_ns, p.stat().st_size] for p in files if p.is_file()}
    assert before == after
    assert (execution / "report.md").exists()
    write_json(root / "published-reference-acceptance.json", {'status': 'pass', 'recommended_action': inspection['recommended_action'], 'execution_ref': feedback['execution_ref'], 'result_ref': feedback['result_ref'], 'published_result_reused': True, 'runtime_and_result_files_unchanged': before == after})


def test_unpublished_admission_directory_recovers_same_execution():
    request, root, outcome, execution = _existing_synthetic_session()
    plan = execution / "plan/admitted"
    pending = plan.with_name(".admitted.tmp")
    assert plan.resolve().is_relative_to(execution) and pending.resolve().is_relative_to(execution)
    # 正式准入在临时目录完整落盘、原子发布前中断的目录形态。
    plan.rename(pending)
    events = (execution / "run/events.jsonl").read_bytes()
    feedback = evaluate(request, outcome["candidate_id"])
    assert acceptable(feedback), feedback
    assert plan.is_dir() and not pending.exists()
    retained = execution / "interrupted-admission/attempt-0000"
    assert retained.is_dir()
    assert (execution / "run/events.jsonl").read_bytes() == events
    assert len(list(execution.parent.glob("*/execution.json"))) == 1
    assert feedback["execution_ref"] == str(execution)
    write_json(root / "admission-acceptance.json", {'status': 'pass', 'execution_ref': feedback['execution_ref'], 'execution_count': 1, 'interrupted_material_ref': str(retained), 'runtime_events_unchanged': True})
