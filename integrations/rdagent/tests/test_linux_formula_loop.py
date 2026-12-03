"""显式合成请求上的真实 Linux RD / Windows RP 闭环与阶段恢复。"""
import asyncio
import json
import os
import sys
import pytest
from quantwitness_rdagent.contracts import FrozenRequest

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="跨系统验收需要 Linux RD 与 Windows RP")


def test_real_formula_loop_and_resume_without_duplicate_execution(monkeypatch):
    request_file = os.environ.get("RD_FORMULA_TEST_REQUEST")
    if not request_file:
        pytest.skip("设置 RD_FORMULA_TEST_REQUEST 指向 prepare_formula_loop 准备的合成请求")
    request = FrozenRequest.load(request_file)
    assert request.payload["development_scope"].get("synthetic") is True
    root = request.session_root
    monkeypatch.setenv("ARTIFACT_SIGNING_KEY_PATH", str(root / "rd-signing.key"))
    monkeypatch.setenv("LOG_TRACE_PATH", str(root / "rd-logs"))
    monkeypatch.setenv("WORKSPACE_PATH", str(root / "rd-workspace"))
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from rdagent.core.conf import RD_AGENT_SETTINGS
    from rdagent.log.conf import LOG_SETTINGS
    from rdagent.log import rdagent_logger
    monkeypatch.setattr(RD_AGENT_SETTINGS, "artifact_signing_key_path", root / "rd-signing.key")
    monkeypatch.setattr(LOG_SETTINGS, "trace_path", str(root / "rd-logs"))
    rdagent_logger.set_storages_path(root / "rd-logs")
    from rdagent.oai.backend.base import APIBackend
    import sqlite3
    def forbidden(*args, **kwargs):
        raise AssertionError("合成离线闭环不得连接数据库或调用实时模型")
    monkeypatch.setattr(APIBackend, "__init__", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    from quantwitness_rdagent.loop import RPLoop
    from quantwitness_rdagent.execution import RPExecutionBridge
    from quantwitness_rdagent.feedback import acceptable
    outcome_path = root / "outcome.json"
    if not outcome_path.exists():
        asyncio.run(RPLoop(request).run(loop_n=1))
    outcome = json.loads(outcome_path.read_text(encoding="utf-8"))
    bad = json.loads((root / "candidates/candidate-0000/feedback.json").read_text(encoding="utf-8"))
    assert bad["execution_status"] == "failed"
    assert acceptable(outcome)
    assert outcome["candidate_id"] == "candidate-0001"
    assert outcome["allowed_metrics"] == {}
    candidate = root / "candidates/candidate-0001"
    execution = request._local_path(outcome["execution_ref"])
    attempts = (root / "coder-attempts.json").read_bytes()
    assert len(json.loads(attempts)) == 2
    def run_state():
        paths = [execution / "run/events.jsonl", *sorted((execution / "run/checkpoints").rglob("*")),
                 *sorted(request._local_path(outcome["result_ref"]).rglob("*"))]
        return {str(path): (path.stat().st_mtime_ns, path.stat().st_size) for path in paths if path.is_file()}
    before = run_state()
    snapshots = root / "rd-logs/__session__"
    latest = RPLoop.load(snapshots, checkout=False)
    assert latest.step_idx[0] == 5
    # RP 已成功，但 RD 仅保存 propose 时，重入编码复用正式候选与 execution。
    restored = RPLoop.load(snapshots / "0/0_propose", checkout=False)
    assert restored.step_idx[0] == 1
    asyncio.run(restored._run_step(0))
    asyncio.run(restored._run_step(0))
    assert acceptable(restored.loop_prev_out[0]["running"])
    assert (root / "coder-attempts.json").read_bytes() == attempts
    assert len(list((candidate / "workspace/.research/executions").glob("*/execution.json"))) == 1
    assert run_state() == before
    bridge = RPExecutionBridge(request)
    report = execution / "report.md"
    # 只移动本次显式合成会话的小型输出，模拟相邻落盘阶段中断；保留原件。
    backup = root / "recovery-evidence"
    backup.mkdir(exist_ok=True)
    report.rename(backup / "report-before.md")
    resumed = bridge.evaluate("candidate-0001")
    assert acceptable(resumed) and report.is_file()
    assert run_state() == before
    report.rename(backup / "report-recovered.md")
    assert acceptable(bridge.evaluate("candidate-0001"))
    assert report.is_file() and run_state() == before
    from quantwitness_rdagent.contracts import write_json
    write_json(root / "acceptance.json", {
        "status": "pass", "scope": "synthetic_offline_formula_loop",
        "candidate_sequence": [
            {'candidate_id': 'candidate-0000', 'execution_status': bad['execution_status']},
            {'candidate_id': outcome['candidate_id'], 'execution_status': outcome['execution_status']},
        ],
        "execution_ref": outcome["execution_ref"], "result_ref": outcome["result_ref"],
        "correct_candidate_execution_count": 1, "restored_from_step": "propose",
        "missing_report_recovered": True, "runtime_files_before": before,
        "runtime_files_after": run_state(), "runtime_files_unchanged": run_state() == before,
        "allowed_metrics": outcome["allowed_metrics"], "live_model_calls": 0,
    })
