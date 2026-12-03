"""工作区在 Result 发布后直接报告，并保留原执行的恢复边界。"""

import json
from pathlib import Path

from research_pipeline.cli import main

from test_workspace_flow import _command, _install_services
from test_workspace_flow import forbid_database as forbid_database
from test_workspace_continuation import _stub_result_controls


def test_workspace_success_has_result_and_report_without_verification(monkeypatch, tmp_path, capsys):
    calls, captured = _install_services(monkeypatch)
    assert main(_command(tmp_path)) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    assert data["status"] == data["execution_status"] == "succeeded"
    assert data["result_directory"]
    assert data["result_id"]
    assert data["result_store"]
    assert data["report_path"]
    assert calls == ["admit", "run", "report"]
    assert captured["report"]["result"] == data["result_directory"]
    assert not any("verif" in key for key in data)
    execution = Path(data["execution_root"])
    assert not (execution / "verification").exists()
    continuation = json.loads((execution / "continuation.json").read_text(encoding="utf-8"))
    assert not any("verif" in key for key in continuation["arguments"])
    assert "verify" not in continuation["outcome"]["stages"]


def test_report_retry_keeps_result_and_does_not_restart_research(monkeypatch, tmp_path, capsys):
    _install_services(monkeypatch, fail="report")
    argv = _command(tmp_path)
    assert main(argv) == 1
    failed = json.loads(capsys.readouterr().out)["data"]
    assert failed["execution_status"] == "succeeded"
    assert failed["next_command_argv"][3] == "report"
    assert failed["next_command_argv"][4:6] == ["--result", failed["result_directory"]]
    calls, captured = _install_services(monkeypatch)
    _stub_result_controls(monkeypatch)
    assert main(argv + ["--execution-id", failed["execution_id"]]) == 0
    resumed = json.loads(capsys.readouterr().out)["data"]
    assert calls == ["report"]
    for name in ("execution_id", "result_id", "result_directory", "result_store"):
        assert resumed[name] == failed[name]
    assert captured["report"]["result"] == failed["result_directory"]
