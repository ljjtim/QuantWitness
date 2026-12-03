"""Linux 的真实 RD 调度、签名会话与零模型调用边界。"""
import asyncio
import os
import sys
from pathlib import Path
import pytest
from test_request_and_recovery import request_payload
from quantwitness_rdagent.contracts import FrozenRequest

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="固定 RD 依赖运行于独立 Linux 环境")



@pytest.fixture(autouse=True)
def isolated_rd_runtime(tmp_path, monkeypatch):
    """每个测试独占上游缓存配置、日志和签名路径。"""
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from rdagent.core.conf import RD_AGENT_SETTINGS
    from rdagent.log.conf import LOG_SETTINGS
    from rdagent.log import rdagent_logger
    monkeypatch.setattr(RD_AGENT_SETTINGS, "artifact_signing_key_path", tmp_path / "rd-signing.key")
    monkeypatch.setattr(LOG_SETTINGS, "trace_path", str(tmp_path / "logs"))
    rdagent_logger.set_storages_path(tmp_path / "logs")

def test_real_loop_propose_dump_and_resume_without_live_calls(tmp_path, monkeypatch):
    monkeypatch.setenv("LOG_TRACE_PATH", str(tmp_path / "logs"))
    monkeypatch.setenv("ARTIFACT_SIGNING_KEY_PATH", str(tmp_path / "rd-signing.key"))
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    import sqlite3
    def forbidden(*args, **kwargs):
        raise AssertionError("离线循环不得连接数据库或调用模型")
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    from rdagent.oai.backend.base import APIBackend
    monkeypatch.setattr(APIBackend, "__init__", forbidden)
    from rdagent.core.conf import RD_AGENT_SETTINGS
    RD_AGENT_SETTINGS.artifact_signing_key_path = tmp_path / "rd-signing.key"
    from quantwitness_rdagent.loop import RPLoop
    request = FrozenRequest.from_dict(request_payload(tmp_path / "session"))
    loop = RPLoop(request)
    assert loop.steps == ["propose", "coding", "running", "feedback", "record"]
    asyncio.run(loop._run_step(0))
    assert loop.step_idx[0] == 1
    saved = tmp_path / "session.pkl"
    loop.dump(saved)
    restored = RPLoop.load(saved, checkout=False)
    assert restored.step_idx[0] == 1
    assert restored.request.payload == request.payload
    assert restored.loop_prev_out[0]["propose"].sub_tasks[0].name == "formula-test"


class CompileFailureBridge:
    """仅给编码预算测试执行真实 Python 语法检查，不冒充 RP 验收。"""
    def __init__(self, request):
        from quantwitness_rdagent.execution import RPExecutionBridge
        self.delegate = RPExecutionBridge(request)
        self.request = request

    def candidate(self, source):
        return self.delegate.candidate(source)

    def evaluate(self, candidate_id):
        import json
        from quantwitness_rdagent.contracts import write_json
        source = self.request.session_root / "candidates" / candidate_id / "compute.py"
        try:
            compile(source.read_text(encoding="utf-8"), str(source), "exec")
        except SyntaxError as exc:
            evidence = {'candidate_id': candidate_id, 'command_status': 'failed', 'execution_status': 'not_run', 'diagnostics': [str(exc)]}
        else:
            raise AssertionError("预算负例只能提供真实语法错误")
        write_json(source.parent / "feedback.json", evidence)
        return evidence


def test_costeer_repeated_failed_response_exhausts_persistent_attempts(tmp_path, monkeypatch):
    import json
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from rdagent.core.conf import RD_AGENT_SETTINGS
    RD_AGENT_SETTINGS.artifact_signing_key_path = tmp_path / "rd-signing.key"
    from rdagent.core.exception import CoderError
    from quantwitness_rdagent.scenario import RPScenario, RPTask, RPExperiment
    from quantwitness_rdagent.coder import build_coder
    payload = request_payload(tmp_path / "session")
    payload["runtime_binding"]["fixed_responses"] = ["def broken(:"]
    request = FrozenRequest.from_dict(payload)
    bridge = CompileFailureBridge(request)
    scenario = RPScenario(request)
    coder = build_coder(scenario, bridge)
    with pytest.raises(CoderError, match="All tasks are failed"):
        coder.develop(RPExperiment([RPTask(request)]))
    attempts = json.loads((request.session_root / "coder-attempts.json").read_text(encoding="utf-8"))
    assert len(attempts) == 3
    assert {item["candidate_id"] for item in attempts} == {"candidate-0000"}
    assert len(coder.evolve_agent.evolving_trace) == 3
    resumed = build_coder(scenario, CompileFailureBridge(request))
    with pytest.raises(RuntimeError, match="次数已耗尽"):
        resumed.develop(RPExperiment([RPTask(request)]))
    assert json.loads((request.session_root / "coder-attempts.json").read_text(encoding="utf-8")) == attempts


def test_failed_coding_restores_last_successful_rd_snapshot(tmp_path, monkeypatch):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from rdagent.core.conf import RD_AGENT_SETTINGS
    RD_AGENT_SETTINGS.artifact_signing_key_path = tmp_path / "rd-signing.key"
    from rdagent.core.exception import CoderError
    from quantwitness_rdagent.loop import RPLoop
    from quantwitness_rdagent.coder import build_coder, RPCodeWorkspace
    payload = request_payload(tmp_path / "session")
    payload["runtime_binding"]["fixed_responses"] = ["def broken(:"]
    request = FrozenRequest.from_dict(payload)
    loop = RPLoop(request)
    loop.session_folder = tmp_path / "__session__"
    loop.bridge = CompileFailureBridge(request)
    loop.coder = build_coder(loop.scenario, loop.bridge)
    asyncio.run(loop._run_step(0))
    with pytest.raises(CoderError):
        asyncio.run(loop._run_step(0))
    restored = RPLoop.load(loop.session_folder, checkout=False)
    assert restored.step_idx[0] == 1
    assert "coding" not in restored.loop_prev_out[0]
    with pytest.raises(RuntimeError, match="次数已耗尽"):
        asyncio.run(restored._run_step(0))
    workspace = RPCodeWorkspace(loop.bridge, "candidate-0000")
    workspace.feedback_ref = {'execution_ref': 'first'}
    workspace.create_ws_ckp()
    workspace.candidate_id = "later"
    workspace.feedback_ref = {"execution_ref": "later"}
    workspace.recover_ws_ckp()
    assert workspace.candidate_id == "candidate-0000"
    assert workspace.feedback_ref == {'execution_ref': 'first'}
