"""会话查看仅使用既有收据，恢复请求不能混用。"""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from quantwitness_rdagent.contracts import write_json
from quantwitness_rdagent.session_inspection import inspect_session, check_frozen_request
from test_campaign import prepare


def snapshot(root):
    return {str(p): (p.read_bytes(), p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


def test_not_started_is_readonly(tmp_path):
    payload = prepare(tmp_path)
    root = Path(payload["session_root"])
    assert not root.exists()
    before = snapshot(tmp_path)
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "not_started"
    assert result["next_action"] == "campaign-run"
    assert not root.exists() and snapshot(tmp_path) == before


@pytest.mark.parametrize("outcome", [False, True])
def test_changed_request_precedes_saved_outcome(tmp_path, outcome):
    payload = prepare(tmp_path)
    root = Path(payload["session_root"])
    write_json(root / "request.json", payload)
    if outcome:
        write_json(root / "outcome.json", {"status": "completed", "selected_candidate_id": "old"})
    payload["budget"]["rounds"] += 1
    before = snapshot(tmp_path)
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "request_mismatch"
    assert result["changed_fields"] == ["budget.rounds"]
    assert result["next_action"] == "use_frozen_request_or_new_session"
    assert "selected_candidate_id" not in result
    with pytest.raises(ValueError, match="budget.rounds"):
        check_frozen_request(payload)
    assert snapshot(tmp_path) == before


def test_incomplete_and_pending_round(tmp_path):
    payload = prepare(tmp_path)
    root = Path(payload["session_root"])
    write_json(root / "request.json", payload)
    assert inspect_session(payload, command="campaign-inspect")["status"] == "incomplete"
    write_json(root / "rounds/0000/proposal.json", {"candidate_id": "baseline"})
    before = snapshot(tmp_path)
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "interrupted" and result["completed_rounds"] == 0
    assert result["pending_rounds"] == [{"round": "0000", "saved_stages": ["proposal"]}]
    assert snapshot(tmp_path) == before


def test_diagnostic_without_reference_and_live_owner(tmp_path):
    import psutil
    payload = prepare(tmp_path)
    root = Path(payload["session_root"])
    write_json(root / "request.json", payload)
    candidate = root / "candidates/baseline"
    diagnostic = {'failed_stage': 'run', 'diagnostics': [{'error_code': 'package_execution_process_interrupted'}]}
    write_json(candidate / "execution-diagnostic.json", diagnostic)
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "interrupted" and result["next_action"] == "campaign-resume"
    assert result["executions"][0]["diagnostic"] == diagnostic
    write_json(candidate / ".package-execution.lock", {"pid": os.getpid(), "process_started_at": psutil.Process().create_time()})
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "running" and result["next_action"] == "wait"
    write_json(candidate / ".package-execution.lock", {"pid": os.getpid(), "process_started_at": 0.0})
    assert inspect_session(payload, command="campaign-inspect")["status"] == "interrupted"


def test_nested_model_receipt_and_completed_diagnostic(tmp_path):
    payload = prepare(tmp_path)
    root = Path(payload["session_root"])
    write_json(root / "request.json", payload)
    candidate = root / "branches/model/experiments/model_0001/candidates/baseline"
    write_json(candidate / "execution-ref.json", {"execution_id": "x", "execution_root": "/run/x"})
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "interrupted" and result["executions"][0]["execution_id"] == "x"
    write_json(root / "rounds/0000/record.json", {"status": "evaluated", "metrics": {"execution_ref": "/run/x"}})
    assert inspect_session(payload, command="campaign-inspect")["status"] == "incomplete"
    write_json(root / "outcome.json", {"status": "completed", "holdout_evaluated": False})
    before = snapshot(tmp_path)
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "completed" and result["next_action"] is None
    assert snapshot(tmp_path) == before


@pytest.mark.parametrize("kind", ["factor", "model", "joint"])
def test_research_cli_inspect_has_no_heavy_imports(tmp_path, kind):
    # 只需请求字段差异即可诊断，无需读取材料或构建研究会话。
    root = tmp_path / "session"
    payload = {"session_root": str(root), "budget": {"rounds": 2}, "research_kind": kind + "_research"}
    write_json(root / "request.json", payload)
    payload["budget"]["rounds"] = 3
    request = tmp_path / "request.json"
    write_json(request, payload)
    code = """
import importlib.abc, runpy, sys
class RejectHeavy(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'rdagent','torch','qlib','numpy','pandas','pyarrow'}:
            raise AssertionError('inspect加载了重依赖: ' + fullname)
sys.meta_path.insert(0, RejectHeavy())
sys.argv = ['quantwitness_rdagent', sys.argv[1], '--request', sys.argv[2]]
runpy.run_module('quantwitness_rdagent', run_name='__main__')
"""
    before = snapshot(tmp_path)
    result = subprocess.run([sys.executable, "-B", "-c", code, kind + "-inspect", str(request)],
                            text=True, capture_output=True, check=True)
    assert json.loads(result.stdout)["status"] == "request_mismatch"
    assert snapshot(tmp_path) == before


@pytest.mark.parametrize("kind", ["factor", "model", "joint", "campaign", "formula"])
def test_valid_cli_inspect_without_heavy_dependencies(tmp_path, kind):
    import importlib.util
    if kind in {"factor", "model", "joint"}:
        path = Path(__file__).resolve().parents[1] / "examples" / (kind + "_research") / "prepare.py"
        spec = importlib.util.spec_from_file_location("inspect_example", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.build(tmp_path / "example")
        payload = json.loads((tmp_path / "example/request.json").read_text(encoding="utf-8"))
        command = kind + "-inspect"
    elif kind == "formula":
        from test_request_and_recovery import request_payload
        payload = request_payload(tmp_path / "session")
        command = "inspect"
    else:
        payload = prepare(tmp_path)
        command = "campaign-inspect"
    request = tmp_path / "request.json"
    write_json(request, payload)
    root = Path(payload.get("session_root", payload.get("runtime_binding", {}).get("linux_session_root", "")))
    write_json(root / "request.json", payload)
    code = """
import importlib.abc, runpy, sys
class RejectHeavy(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'rdagent','torch','qlib','numpy','pandas','pyarrow'}:
            raise AssertionError('inspect加载了重依赖: ' + fullname)
sys.meta_path.insert(0, RejectHeavy())
sys.argv = ['quantwitness_rdagent', sys.argv[1], '--request', sys.argv[2]]
runpy.run_module('quantwitness_rdagent', run_name='__main__')
"""
    before = snapshot(tmp_path)
    completed = subprocess.run([sys.executable, "-B", "-c", code, command, str(request)],
                               text=True, capture_output=True, check=True)
    result = json.loads(completed.stdout)
    assert result["status"] == "incomplete" and result["request_consistent"] is True
    assert snapshot(tmp_path) == before


def test_unresolved_model_call_is_not_suggested_for_automatic_retry(tmp_path):
    payload = prepare(tmp_path)
    root = Path(payload["session_root"])
    write_json(root / "request.json", payload)
    write_json(root / "calls/propose-00.json", {"status": "reserved", "transport": "live", "request": {"prompt": "私有提示"}})
    result = inspect_session(payload, command="campaign-inspect")
    assert result["status"] == "interrupted" and result["next_action"] == "review_model_calls"
    assert result["unresolved_model_calls"][0]["error_code"] == "model_call_outcome_unknown"
    assert "私有提示" not in json.dumps(result, ensure_ascii=False)


def test_waiting_next_round_observes_completed_outcome(tmp_path):
    import asyncio
    from types import SimpleNamespace
    from quantwitness_rdagent.research_loop import wait_for_record
    write_json(tmp_path / "outcome.json", {"status": "incomplete"})
    class Stop(Exception):
        pass
    session = SimpleNamespace(root=tmp_path, history=lambda: [])
    async def wait():
        with pytest.raises(Stop):
            await asyncio.wait_for(wait_for_record(session, 2, Stop), timeout=0.1)
    asyncio.run(wait())
