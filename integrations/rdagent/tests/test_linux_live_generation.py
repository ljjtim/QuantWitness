"""真实CoSTEER的生成修复调度，执行端只做测试语法检查。"""
import json
import pickle
import sys

import pytest

from quantwitness_rdagent.contracts import FrozenRequest, write_json
from quantwitness_rdagent.generation import model_environment
from test_live_generation import fake_model, live_payload, response, SOURCE
from syntax_bridge_support import SyntaxTestBridge

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="CoSTEER运行于独立Linux环境")


@pytest.fixture(autouse=True)
def runtime(tmp_path, monkeypatch):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from rdagent.core.conf import RD_AGENT_SETTINGS
    from rdagent.log.conf import LOG_SETTINGS
    from rdagent.log import rdagent_logger
    monkeypatch.setattr(RD_AGENT_SETTINGS, "artifact_signing_key_path", tmp_path / "rd-signing.key")
    monkeypatch.setattr(LOG_SETTINGS, "trace_path", str(tmp_path / "logs"))
    rdagent_logger.set_storages_path(tmp_path / "logs")


def make_coder(request):
    from quantwitness_rdagent.scenario import RPScenario
    from quantwitness_rdagent.coder import build_coder
    return build_coder(RPScenario(request), SyntaxTestBridge(request))


def develop(coder, request):
    from quantwitness_rdagent.scenario import RPTask, RPExperiment
    return coder.develop(RPExperiment([RPTask(request)]))


def test_live_costeer_repairs_and_resumes_without_repeated_calls(tmp_path, monkeypatch):
    request = FrozenRequest.from_dict(live_payload(tmp_path / "session"))
    prompts = []
    def generate(env_path, prompt, maximum):
        prompts.append(prompt)
        return response("def invalid(:" if len(prompts) == 1 else SOURCE)
    fake_model(monkeypatch, generate)
    coder = make_coder(request)
    with model_environment(tmp_path / "private.env"):
        experiment = develop(coder, request)
    assert experiment.sub_workspace_list[0].candidate_id == "candidate-0001"
    assert "SyntaxError" in prompts[1] and "def invalid(:" in prompts[1]
    assert len(prompts) == 2
    with model_environment(tmp_path / "private.env"):
        restored = develop(make_coder(request), request)
    assert restored.sub_workspace_list[0].candidate_id == "candidate-0001"
    assert len(prompts) == 2
    assert b"private.env" not in pickle.dumps(coder)


def test_user_baseline_feedback_stub_precedes_model_repair(tmp_path, monkeypatch):
    payload = live_payload(tmp_path / "session")
    payload["code_generation"]["initial_source"] = SOURCE.replace("return None", "return 999")
    request = FrozenRequest.from_dict(payload)
    prompts = []
    def generate(env_path, prompt, maximum):
        assert (request.session_root / "candidates/candidate-0000/feedback.json").is_file()
        prompts.append(prompt)
        return response()
    fake_model(monkeypatch, generate)
    with model_environment(tmp_path / "private.env"):
        experiment = develop(make_coder(request), request)
    attempts = json.loads((request.session_root / "coder-attempts.json").read_text(encoding="utf-8"))
    assert attempts[0]["source_kind"] == "user_baseline"
    assert len(prompts) == 1 and "TypeError" in prompts[0]
    assert experiment.sub_workspace_list[0].candidate_id == "candidate-0001"


def test_response_saved_before_candidate_crash_is_reused(tmp_path, monkeypatch):
    request = FrozenRequest.from_dict(live_payload(tmp_path / "session"))
    calls = []
    def generate(*args):
        calls.append(1)
        return response()
    fake_model(monkeypatch, generate)
    coder = make_coder(request)
    def interrupted(source):
        raise InterruptedError("候选落盘前中断")
    monkeypatch.setattr(coder.evolving_strategy.bridge if hasattr(coder, "evolving_strategy") else coder.evolve_agent.evolving_strategy.bridge,
                        "candidate", interrupted)
    with model_environment(tmp_path / "private.env"):
        with pytest.raises(InterruptedError):
            develop(coder, request)
        experiment = develop(make_coder(request), request)
    assert len(calls) == 1
    assert experiment.sub_workspace_list[0].candidate_id == "candidate-0000"


@pytest.mark.parametrize("stage,code", [("run", "resource_measurement_unavailable"), ("report", "OSError"),
                                       ("report", "report_process_failed")])
@pytest.mark.parametrize("recovers", [False, True])
def test_infrastructure_reuses_candidate_without_paid_repair(tmp_path, monkeypatch, stage, code, recovers):
    request = FrozenRequest.from_dict(live_payload(tmp_path / "session"))
    calls = []
    def generate(*args):
        calls.append(1)
        return response()
    fake_model(monkeypatch, generate)
    coder = make_coder(request)
    bridge = coder.evolving_strategy.bridge
    original = SyntaxTestBridge.evaluate
    evaluated = []
    def evaluate(self, candidate_id):
        evaluated.append(candidate_id)
        if recovers and len(evaluated) == 2:
            return original(self, candidate_id)
        evidence = {'candidate_id': candidate_id, 'command_status': 'failed', 'execution_status': 'failed', 'diagnostics': [{'stage': stage, 'error_type': 'RuntimeWorkerError', 'error_code': code}]}
        write_json(request.session_root / "candidates" / candidate_id / "feedback.json", evidence)
        return evidence
    monkeypatch.setattr(SyntaxTestBridge, "evaluate", evaluate)
    with model_environment(tmp_path / "private.env"):
        if recovers:
            experiment = develop(coder, request)
            assert experiment.sub_workspace_list[0].candidate_id == "candidate-0000"
        else:
            with pytest.raises(RuntimeError, match="停止模型调用"):
                develop(coder, request)
    assert evaluated == ["candidate-0000", "candidate-0000"]
    assert len(calls) == 1
    assert len(json.loads((request.session_root / "coder-attempts.json").read_text(encoding="utf-8"))) == 1
    assert len(list((request.session_root / "model-calls").glob("call-*.json"))) == 1


def test_resume_persisted_infrastructure_failure_does_not_generate(tmp_path, monkeypatch):
    request = FrozenRequest.from_dict(live_payload(tmp_path / "session"))
    coder = make_coder(request)
    root = request.session_root
    candidate = coder.evolving_strategy.bridge.candidate(SOURCE)
    write_json(root / "coder-attempts.json", [{"attempt": 0, "model_call_index": 0, "candidate_id": candidate}])
    write_json(root / "candidates" / candidate / "feedback.json", {'command_status': 'failed', 'execution_status': 'failed', 'diagnostics': [{'stage': 'run', 'error_code': 'resource_measurement_unavailable'}]})
    def forbidden(*args):
        raise AssertionError("恢复执行不得再次生成源码")
    fake_model(monkeypatch, forbidden)
    with model_environment(tmp_path / "private.env"):
        experiment = develop(coder, request)
    assert experiment.sub_workspace_list[0].candidate_id == candidate
    assert not (root / "model-calls").exists()
