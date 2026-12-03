from __future__ import annotations

import json
from types import SimpleNamespace
from pathlib import Path

import pytest

from research_pipeline.cli import main
from research_pipeline.application import workspace_flow
from research_pipeline.workspace import WorkspaceError, initialize_workspace


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "examples" / "equity_cross_section" / "package"


@pytest.fixture(autouse=True)
def forbid_database(monkeypatch):
    import duckdb

    def forbidden(*args, **kwargs):
        raise AssertionError("Workspace 编排测试不得访问数据库")

    monkeypatch.setattr(duckdb, "connect", forbidden)


def test_workspace_copies_complete_package_and_preserves_source(tmp_path):
    before = {str(path.relative_to(PACKAGE)): path.read_bytes() for path in PACKAGE.rglob("*.yaml")}
    root = tmp_path / "copied"
    initialize_workspace(root, from_package=PACKAGE)
    for relative, content in before.items():
        assert (root / "package" / relative).read_bytes() == content
        assert (PACKAGE / relative).read_bytes() == content
    assert len(list((root / "package").rglob("*.yaml"))) == 4


def test_workspace_copy_rejects_existing_target_and_invalid_source(tmp_path):
    existing = tmp_path / "existing"
    existing.mkdir()
    with pytest.raises(WorkspaceError, match="必须不存在"):
        initialize_workspace(existing, from_package=PACKAGE, allow_existing=True)
    draft = initialize_workspace(tmp_path / "draft")
    target = tmp_path / "invalid-copy"
    with pytest.raises(ValueError):
        initialize_workspace(target, from_package=draft.package_root)
    assert not target.exists()


def _install_services(monkeypatch, *, fail=None, finalized=True):
    calls = []
    arguments = {}

    def capture(stage, args):
        calls.append(stage)
        arguments[stage] = vars(args).copy()
        if stage == fail:
            raise ValueError("测试阶段失败：" + stage)

    def package(args, *, documents=None):
        stage = args.package_command
        capture(stage, args)
        return {"output": args.output, "execution_ready": True}

    def prepare(args, *, documents=None, package=None):
        capture("admit", args)
        if fail == "admit":
            raise ValueError("测试阶段失败：admit")
        output = Path(args.output)
        prepared = SimpleNamespace(
            directory=output, manifest={}, admitted={}, dag=SimpleNamespace(),
            recipe=SimpleNamespace(nodes=()), registry=SimpleNamespace(),
            minute_scope_inputs={},
        )
        return {"output": str(output), "execution_ready": True}, prepared

    def run(args, *, prepared_plan=None, runtime_options=None):
        capture("run", args)
        if runtime_options is not None:
            arguments["run"].update(runtime_options.to_dict())
        return {
            "status": "result_finalized" if finalized else "succeeded",
            "result_id": "a" * 64,
            "runtime_run_id": "b" * 64,
            "result_directory": str(Path(args.result_store) / ("a" * 64)),
        }

    def evidence(args):
        capture(args.command, args)
        return {"output": args.output}

    monkeypatch.setattr(workspace_flow.research_package, "_execute", package)
    monkeypatch.setattr(workspace_flow.research_plan, "prepare_package", prepare)
    monkeypatch.setattr(
        workspace_flow.research_package,
        "_declared_resource_summary",
        lambda plan, registry: {"nodes": [], "summary": {}},
    )
    monkeypatch.setattr(workspace_flow.research_run, "_execute", run)
    monkeypatch.setattr(workspace_flow.result_delivery, "_execute", evidence)
    return calls, arguments


def _command(tmp_path):
    workspace = tmp_path / "workspace"
    initialize_workspace(workspace, from_package=PACKAGE)
    return [
        "workspace", "execute", "--workspace", str(workspace),
        "--catalog-lock", str(tmp_path / "catalog"), "--data-db", str(tmp_path / "readonly.duckdb"),
        "--extension-bundle", "operator-bundle", "--json",
    ]


def test_workspace_execute_delegates_same_inputs_and_result(monkeypatch, tmp_path, capsys):
    calls, args = _install_services(monkeypatch)
    argv = [*_command(tmp_path), "--mode", "bounded_parallel", "--workers", "2",
            "--resource-cpu-slots", "3", "--resource-scratch-bytes", "0",
            "--no-temp-limit", "--persist-inputs"]
    assert main(argv) == 0
    payload = json.loads(capsys.readouterr().out)
    data = payload["data"]
    assert calls == ["admit", "run", "report"]
    assert all(status == "pass" for status in data["stages"].values())
    assert data["status"] == "succeeded"
    assert not any("verif" in key for key in data)
    assert data["execution_status"] == "succeeded"
    assert args["run"]["clock"] == "2024-01-09T00:00:00+08:00"
    assert args["run"]["root_seed"] == 1701
    assert args["run"]["plan"] == args["admit"]["output"]
    assert args["admit"]["extension_bundle"] == ["operator-bundle"]
    for name, expected in (
        ("mode", "bounded_parallel"), ("workers", 2), ("resource_cpu_slots", 3),
        ("resource_scratch_bytes", 0), ("no_temp_limit", True), ("persist_inputs", True),
    ):
        assert args["admit"][name] == args["run"][name] == expected
    assert args["report"]["result"] == data["result_directory"]
    assert args["report"]["result_store"] == data["result_store"]
    assert not (Path(data["execution_root"]) / "verification").exists()
    assert not (tmp_path / "readonly.duckdb").exists()
    first_execution = data["execution_id"]
    assert main(argv) == 0
    assert json.loads(capsys.readouterr().out)["data"]["execution_id"] != first_execution


@pytest.mark.parametrize("stage", ["admit", "run", "report"])
def test_workspace_failure_stops_later_services(monkeypatch, tmp_path, capsys, stage):
    calls, args = _install_services(monkeypatch, fail=stage)
    assert main(_command(tmp_path)) == 1
    payload = json.loads(capsys.readouterr().out)
    data = payload["data"]
    sequence = ["admit", "run", "report"]
    assert calls == sequence[:sequence.index(stage) + 1]
    assert data["failed_stage"] == stage
    assert data["stages"][stage] == "fail"
    if stage == "report":
        assert data["result_id"] == "a" * 64
        assert data["execution_status"] == "succeeded"


def test_workspace_requires_finalized_result(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, finalized=False)
    assert main(_command(tmp_path)) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    assert calls[-1] == "run"
    assert "verification_status" not in data
    assert data["stages"]["report"] == "not_run"


@pytest.mark.parametrize("override", [["--clock", "2025-01-01T00:00:00+08:00"], ["--root-seed", "2"]])
def test_workspace_rejects_clock_or_seed_changes_before_allocation(monkeypatch, tmp_path, capsys, override):
    calls, _ = _install_services(monkeypatch)
    assert main(_command(tmp_path) + override) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    assert calls == []
    assert data["failed_stage"] == "prepare"
    assert data["stages"]["allocate"] == "not_run"
    assert not (tmp_path / "workspace" / ".research" / "executions").exists()


def test_cli_summary_is_mutually_exclusive_with_full_json(tmp_path):
    assert main(["workspace", "inspect", "--workspace", str(tmp_path), "--json", "--summary"]) == 2


def test_resource_advice_only_counts_project_processes(monkeypatch):
    from types import SimpleNamespace
    from research_pipeline.platform import process_budget_advice as budget

    monkeypatch.setattr(budget.sys, "platform", "linux")
    lint = {"checks": {"resources": {"nodes": [
        {"node_id": "core", "implementation_scope": "core", "resource_profile": {"process_slots": 1}},
        {"node_id": "project", "implementation_scope": "project", "resource_profile": {"process_slots": 1}},
    ]}}}
    args = SimpleNamespace()
    advice = workspace_flow._resource_advice(lint, args)
    assert len(advice) == 1
    assert advice[0]["node_id"] == "project"
    assert advice[0]["status"] == "configuration_insufficient"
    assert advice[0]["declared_slots"] == 1


def test_workspace_cannot_be_created_inside_source(tmp_path):
    source = initialize_workspace(tmp_path / "source", from_package=PACKAGE).package_root
    before = {path.relative_to(source): path.read_bytes() for path in source.rglob("*") if path.is_file()}
    with pytest.raises(WorkspaceError, match="不能位于来源研究包内"):
        initialize_workspace(source / "nested", from_package=source)
    assert not (source / "nested").exists()
    assert before == {path.relative_to(source): path.read_bytes() for path in source.rglob("*") if path.is_file()}


@pytest.mark.parametrize("stage", ["report"])
def test_workspace_failure_suggests_result_bound_followup(monkeypatch, tmp_path, capsys, stage):
    from research_pipeline.cli.parser import build_parser

    calls, args = _install_services(monkeypatch, fail=stage)
    assert main(_command(tmp_path)) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    followup = build_parser().parse_args(data["next_command_argv"][3:])
    assert followup.command == stage
    assert followup.result_store == data["result_store"]
    assert followup.result == data["result_directory"]
    assert followup.output is None


def test_workspace_resource_forecast_stderr_is_quiet_in_machine_modes_and_without_shortages(capsys):
    from types import SimpleNamespace
    from research_pipeline.application.workspace_flow import _emit_resource_forecast

    shortage = {"status": "advisory", "shortages": [{"node_id": "sim", "dimension": "memory_bytes"}]}
    clear = {"status": "advisory", "shortages": []}

    _emit_resource_forecast(SimpleNamespace(json=True, summary=False), shortage)
    _emit_resource_forecast(SimpleNamespace(json=False, summary=True), shortage)
    _emit_resource_forecast(SimpleNamespace(json=False, summary=False), clear)
    assert capsys.readouterr().err == ""

    _emit_resource_forecast(SimpleNamespace(json=False, summary=False), shortage)
    assert "资源建议:" in capsys.readouterr().err


def test_workspace_finish_suggests_lean_html_report_only_for_unique_lean_result(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from research_pipeline.application.workspace_flow import _lean_html_report_suggestion
    from research_pipeline.cli.parser import build_parser

    monkeypatch.setattr(
        "research_pipeline.results.delivery.inspect_result_bundle",
        lambda result_dir, result_store=None: SimpleNamespace(result_id="r1", tables=()),
    )
    monkeypatch.setattr(
        "research_pipeline.evidence.lean_report.build_default_lean_report_request",
        lambda bundle: {"contract_version": "lean-research-report-v1"},
    )
    suggestion = _lean_html_report_suggestion(str(tmp_path / "res"), str(tmp_path / "store"), tmp_path / "exec")
    parsed = build_parser().parse_args(suggestion["next_command_argv"][3:])
    assert parsed.command == "report"
    assert parsed.format == "html"
    assert parsed.result == str(tmp_path / "res")
    assert parsed.output == str(tmp_path / "exec" / "report.html")

    monkeypatch.setattr(
        "research_pipeline.evidence.lean_report.build_default_lean_report_request",
        lambda bundle: (_ for _ in ()).throw(ValueError("not lean")),
    )
    assert _lean_html_report_suggestion(str(tmp_path / "res"), str(tmp_path / "store"), tmp_path / "exec") == {}
