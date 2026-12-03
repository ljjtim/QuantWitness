"""真实上游LoopMeta阶段和快照恢复；固定本地阶段不产生金融指标。"""
import asyncio
import importlib
import json
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="固定上游运行环境为Linux")


class FixedSession:
    """记录本地调度结果，不替代正式研究评价。"""
    def __init__(self, root):
        self.root = root
        self.payload = {"budget": {"rounds": 2}}

    def history(self):
        return [json.loads(p.read_text()) for p in sorted(self.root.glob("rounds/*/record.json"))]

    def propose(self, index):
        return {"round": index, "response": "固定本地响应"}

    def evaluate(self, index, proposal):
        path = self.root / "rounds" / str(index) / "evaluation.json"
        if path.exists():
            return json.loads(path.read_text())
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(proposal))
        return proposal

    def reflect(self, index, evaluation):
        return {**evaluation, "reflection": "本地阶段完成"}

    def record(self, index, reflected):
        path = self.root / "rounds" / str(index) / "record.json"
        path.write_text(json.dumps(reflected))
        if index == 1:
            (self.root / "outcome.json").write_text(json.dumps({"status": "completed", "holdout_evaluated": False}))
        return reflected


@pytest.mark.parametrize("kind", ["factor", "model", "joint"])
def test_real_meta_pause_restore_and_completed_readonly(tmp_path, monkeypatch, kind):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from quantwitness_rdagent.research_loop import prepare_loop, run_research_session
    module = importlib.import_module("quantwitness_rdagent." + kind + "_loop")
    cls = getattr(module, kind.capitalize() + "ResearchLoop")
    session = FixedSession(tmp_path)
    loop = prepare_loop(cls, session, resume=False)
    assert cls.__module__ == "quantwitness_rdagent." + kind + "_loop"
    assert loop.steps == ["propose", "evaluate", "reflect", "record"]
    asyncio.run(loop.run(step_n=2, loop_n=2))
    baseline = tmp_path / "rounds/0/evaluation.json"
    before = baseline.read_bytes(), baseline.stat().st_mtime_ns
    assert not session.history()
    restored = prepare_loop(cls, FixedSession(tmp_path), resume=True)
    assert 2 <= restored.step_idx[0] <= 3
    original = FixedSession.evaluate
    def evaluate(self, index, proposal):
        assert index == 1, "恢复不可重新执行已完成的评价阶段"
        return original(self, index, proposal)
    monkeypatch.setattr(FixedSession, "evaluate", evaluate)
    result = run_research_session(cls, FixedSession(tmp_path), resume=True, command=kind)
    assert result["status"] == "completed"
    assert before == (baseline.read_bytes(), baseline.stat().st_mtime_ns)
    files = {str(p): (p.read_bytes(), p.stat().st_mtime_ns) for p in tmp_path.rglob("*") if p.is_file()}
    assert run_research_session(cls, FixedSession(tmp_path), resume=True, command=kind) == result
    assert files == {str(p): (p.read_bytes(), p.stat().st_mtime_ns) for p in tmp_path.rglob("*") if p.is_file()}


def test_completed_factor_keeps_knowledge_export(tmp_path, monkeypatch):
    from quantwitness_rdagent.research_loop import run_research_session
    from quantwitness_rdagent import research_knowledge
    session = FixedSession(tmp_path)
    session.payload["knowledge"] = {"output": str(tmp_path / "knowledge.json")}
    (tmp_path / "outcome.json").write_text('{"status":"completed"}')
    calls = []
    monkeypatch.setattr(research_knowledge, "export_session", lambda *args: calls.append(args))
    assert run_research_session(None, session, resume=True, command="factor")["status"] == "completed"
    assert calls == [(session.root, session.payload["knowledge"]["output"])]
