"""结果消费者直接接收 Result，不依赖运行目录或验证对象。"""

from dataclasses import dataclass
import json
from types import SimpleNamespace

import pytest

from research_pipeline.cli import main
from research_pipeline.cli.parser import build_parser
from research_pipeline.application import result_delivery


@dataclass(frozen=True)
class _Report:
    result_id: str
    claim_level: str

    def to_dict(self):
        return {"result_id": self.result_id, "claim_level": self.claim_level}


def _context():
    return SimpleNamespace(
        snapshot=SimpleNamespace(bundle=SimpleNamespace(result_id="result-1")),
        metrics=(), claim_level="local_only", limitations=("合成样本",),
        research_cost_assumption=None,
    )


@pytest.mark.parametrize("arguments", [
    ["verify", "--result", "result"],
    ["analysis", "run", "--result", "result", "--request", "request.json", "--output", "analysis.json"],
    ["report", "--verification-result", "verification.json"],
    ["report", "--result", "result", "--verifier-bundle", "bundle"],
    ["package", "lint", "--package", "package", "--verifier-bundle", "bundle"],
    ["workspace", "execute", "--workspace", "workspace", "--catalog-lock", "catalog",
     "--verification-process-slots", "2"],
])
def test_retired_commands_and_arguments_are_rejected(arguments):
    with pytest.raises(SystemExit) as error:
        build_parser().parse_args(arguments)
    assert error.value.code == 2


@pytest.mark.parametrize("arguments,field", [
    (["report", "--result", "result"], "result"),
    (["compare", "--left-result", "left", "--right-result", "right"], "left_result"),
    (["export-result", "--result", "result", "--output", "exported"], "result"),
])
def test_result_consumers_parse_direct_result(arguments, field):
    args = build_parser().parse_args(arguments)
    assert getattr(args, field)
    assert not any("verif" in key for key in vars(args))


def test_report_uses_declared_claim_and_writes_result_document(tmp_path, monkeypatch, capsys):
    result = tmp_path / "result"
    result.mkdir()
    output = tmp_path / "report.json"
    calls = []

    def load(path, **kwargs):
        calls.append((path, kwargs))
        return _context()

    monkeypatch.setattr(result_delivery, "load_result_context", load)
    monkeypatch.setattr(result_delivery, "render_result_report", lambda context: "# 研究结果\n")
    monkeypatch.setattr(result_delivery, "build_result_report", lambda context: _Report("result-1", context.claim_level))
    assert main([
        "report", "--result", str(result), "--output", str(output), "--format", "json", "--json",
    ]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert calls == [(str(result), {"result_store": None, "additional_table_ids": ()})]
    assert payload["data"]["claim_level"] == "local_only"
    assert payload["data"]["limitations"] == ["合成样本"]
    assert not any("verif" in key for key in payload["data"])
    assert "verification_status" not in payload["summary"]
    document = json.loads(output.read_text(encoding="utf-8"))
    assert document == {
        "contract_version": "research-result-report-v1",
        "report": {"result_id": "result-1", "claim_level": "local_only"},
    }


def test_export_receives_same_result_context(tmp_path, monkeypatch, capsys):
    result = tmp_path / "result"
    result.mkdir()
    output = tmp_path / "exported"
    context = _context()
    calls = []
    monkeypatch.setattr(result_delivery, "load_result_context", lambda *args, **kwargs: context)

    def export(actual, destination):
        calls.append((actual, destination))
        return output

    monkeypatch.setattr(result_delivery, "export_result", export)
    assert main(["export-result", "--result", str(result), "--output", str(output), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["data"]["output"] == str(output)
    assert calls == [(context, str(output))]


@pytest.mark.parametrize("finalize_status", ["succeeded", "failed"])
def test_published_result_inspection_recommends_report(tmp_path, finalize_status):
    from research_pipeline.application.runtime_lifecycle import _recommend_action

    run_root = tmp_path / "run"
    directory = tmp_path / "results/project/run/result"
    action, reason, command = _recommend_action(
        root=run_root, dag=None, run_status="succeeded", nodes={},
        finalize={
            "status": finalize_status, "result_published": True,
            "result_directory": str(directory),
        },
        identity_issue=None, result_store=str(tmp_path / "results"),
    )
    assert action == "report"
    args = build_parser().parse_args(list(command.argv[3:]))
    assert args.command == "report"
    assert args.result == str(directory)
    assert args.output == str(run_root / "report.md")
    assert not any("verif" in name for name in vars(args))
