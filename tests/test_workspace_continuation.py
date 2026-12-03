"""Workspace 接续只消费正式主链状态，模板变体只改已有参数。"""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from research_pipeline.cli import main
from research_pipeline.application import workspace_flow
from research_pipeline.packages import load_research_package
from research_pipeline.workspace import (
    initialize_workspace, allocate_execution, export_dashboard_manifest, inspect_workspace,
)

from test_workspace_flow import _command, _install_services
from test_workspace_flow import forbid_database as forbid_database


ROOT = Path(__file__).resolve().parents[1]


def _continuation(argv, data):
    return argv + ["--execution-id", data["execution_id"]]


def _stub_result_controls(monkeypatch):
    monkeypatch.setattr(workspace_flow, "_validate_result", lambda outcome: None)
    monkeypatch.setattr(workspace_flow, "record_workspace_result_completion", lambda *args, **kwargs: None)


def test_execute_continues_report_failure_without_rerunning_consumed_holdout(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, fail="report")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    calls, _ = _install_services(monkeypatch)
    _stub_result_controls(monkeypatch)
    assert main(_continuation(argv, data)) == 0
    resumed = json.loads(capsys.readouterr().out)["data"]
    assert calls == ["report"]
    assert resumed["execution_id"] == data["execution_id"]
    assert len(list((tmp_path / "workspace/.research/executions").iterdir())) == 1


def test_succeeded_execution_reuses_existing_report(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch)
    argv = _command(tmp_path)
    assert main(argv) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    Path(data["report_path"]).write_text("研究报告", encoding="utf-8")
    calls.clear()
    _stub_result_controls(monkeypatch)
    assert main(_continuation(argv, data)) == 0
    resumed = json.loads(capsys.readouterr().out)["data"]
    assert resumed["status"] == "succeeded"
    assert calls == []


def test_report_failure_reuses_result(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, fail="report")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    calls, _ = _install_services(monkeypatch)
    _stub_result_controls(monkeypatch)
    assert main(_continuation(argv, data)) == 0
    assert calls == ["report"]


def test_run_failure_uses_formal_resume_and_never_falls_back(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, fail="run")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    (Path(data["execution_root"]) / "run/operator-dag-invocation.json").write_text("{}", encoding="utf-8")
    calls.clear()

    def refused(**kwargs):
        calls.append("resume")
        raise ValueError("holdout 已消费，拒绝重复训练")

    monkeypatch.setattr(workspace_flow.runtime_lifecycle, "_execute", lambda args: {"recommended_action": "resume"})
    monkeypatch.setattr(workspace_flow.research_run, "resume_operator_graph", refused)
    assert main(_continuation(argv, data)) == 1
    resumed = json.loads(capsys.readouterr().out)["data"]
    assert calls == ["resume"]
    assert resumed["execution_id"] == data["execution_id"]


def test_runtime_resume_success_continues_report(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, fail="run")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    (Path(data["execution_root"]) / "run/operator-dag-invocation.json").write_text("{}", encoding="utf-8")
    calls, _ = _install_services(monkeypatch)
    _stub_result_controls(monkeypatch)

    def resumed(**kwargs):
        calls.append("resume")
        return {"status": "result_finalized", "result_id": "a" * 64,
                "result_directory": str(Path(data["execution_root"]) / "results/result")}

    monkeypatch.setattr(workspace_flow.runtime_lifecycle, "_execute", lambda args: {"recommended_action": "resume"})
    monkeypatch.setattr(workspace_flow.research_run, "resume_operator_graph", resumed)
    assert main(_continuation(argv, data)) == 0
    assert calls == ["resume", "report"]


def test_missing_execution_state_rejects_without_allocation(monkeypatch, tmp_path, capsys):
    argv = _command(tmp_path)
    allocated = allocate_execution(tmp_path / "workspace", clock="2024-01-09T00:00:00+08:00", root_seed=1701)
    calls, _ = _install_services(monkeypatch)
    assert main(argv + ["--execution-id", allocated["execution_id"]]) == 1
    assert "拒绝猜测" in json.loads(capsys.readouterr().out)["message"]
    assert calls == []
    assert len(list((tmp_path / "workspace/.research/executions").iterdir())) == 1


def test_corrupted_result_does_not_trigger_new_run(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, fail="report")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    calls.clear()
    assert main(_continuation(argv, data)) == 1
    capsys.readouterr()
    assert calls == []


@pytest.mark.parametrize("relative,parameters", [
    ("examples/equity_cross_section/package", {"project_analysis.outcome_session": "2024-01-04"}),
    ("research_packages/references/c1_equity_intraday_factor", {"feature.winsor_lower": 0.02}),
    ("research_packages/references/c4_ag2406_futures", {"target.contracts": 2}),
])
def test_template_preserves_complete_graph_and_financial_contracts(tmp_path, relative, parameters):
    source = ROOT / relative
    before = load_research_package(source)
    original_files = {path.relative_to(source).as_posix(): path.read_bytes() for path in source.rglob("*.yaml")}
    copied = initialize_workspace(tmp_path / "variant", from_package=source, parameters=parameters)
    after = load_research_package(copied.package_root)
    expected = yaml.safe_load((source / "spec/research.yaml").read_text(encoding="utf-8"))
    for key, value in parameters.items():
        node, field = key.split(".", 1)
        next(item for item in expected["graph"]["nodes"] if item["node_id"] == node)["parameters"][field] = value
    assert yaml.safe_load((copied.package_root / "spec/research.yaml").read_text(encoding="utf-8")) == expected
    assert after.package_hash != before.package_hash
    for relative, content in original_files.items():
        assert (source / relative).read_bytes() == content
        if relative != "spec/research.yaml":
            assert (copied.package_root / relative).read_bytes() == content


def test_parameter_cli_rejects_unknown_type_and_duplicate_before_creating_workspace(tmp_path, capsys):
    source = ROOT / "examples/equity_cross_section/package"
    for assignments in [["unknown.field=2"], ["project_analysis.outcome_session=2"],
                        ['project_analysis.outcome_session="2024-01-03"'] * 2]:
        assert main(["workspace", "init", str(tmp_path / "variant"), "--from-package", str(source),
                     *[arg for value in assignments for arg in ("--parameter", value)], "--json"]) == 1
        capsys.readouterr()
        assert not (tmp_path / "variant").exists()


def test_resource_forecast_is_advice_and_keeps_unknowns(monkeypatch):
    from research_pipeline.cli.parser import build_parser
    args = build_parser().parse_args(["workspace", "execute", "--workspace", "unused", "--catalog-lock", "unused", "--resource-memory-bytes", "10"])
    lint = {"checks": {"resources": {"nodes": [{"node_id": "heavy", "implementation_scope": "core",
            "resource_profile": {"memory_bytes": 20, "temp_bytes": 15, "cpu_slots": 1, "process_slots": 1}}]}}}
    before = vars(args).copy()
    forecast = workspace_flow._resource_forecast(lint, args)
    assert forecast["status"] == "configuration_insufficient"
    assert forecast["nodes"] == lint["checks"]["resources"]["nodes"]
    assert forecast["shortages"] == [{"node_id": "heavy", "dimension": "memory_bytes", "declared": 20, "capacity": 10}]
    assert forecast["input_archive"]["status"] == "unknown"
    assert not any("verif" in key for key in forecast)
    assert vars(args) == before
    assert forecast["budgets_changed"] is False


def test_parameter_cli_creates_a_real_complete_variant(tmp_path, capsys):
    source = ROOT / "research_packages/references/c4_ag2406_futures"
    target = tmp_path / "variant"
    assert main(["workspace", "init", str(target), "--from-package", str(source),
                 "--parameter", "target.contracts=2", "--json"]) == 0
    capsys.readouterr()
    package = load_research_package(target / "package")
    assert next(node for node in package.spec_payload["graph"]["nodes"] if node["node_id"] == "target")["parameters"]["contracts"] == 2


def test_forecast_counts_only_manifest_referenced_archive_files(monkeypatch, tmp_path):
    from research_pipeline.cli.parser import build_parser
    from research_pipeline.data_plane import archived_inputs
    root = tmp_path / "archive"
    (root / "snapshot").mkdir(parents=True)
    (root / "snapshot/part.parquet").write_bytes(b"1234567")
    (root / "unrelated.parquet").write_bytes(b"0" * 100)
    manifest = {"requests": {"prices": {"root": str(root), "kind": "dataset",
                "reference": {"relative_path": "snapshot", "partitions": ["part.parquet"]}}}}
    monkeypatch.setattr(archived_inputs, "load_archived_input_manifest", lambda path: manifest)
    args = build_parser().parse_args(["workspace", "execute", "--workspace", "unused", "--catalog-lock", "unused", "--input-snapshot-manifest", "manifest.json"])
    advice = workspace_flow._resource_forecast({}, args)
    assert advice["input_archive"]["bytes"] == 7
    assert advice["input_archive"]["file_count"] == 1


def test_wrong_result_identity_rejects_without_recomputation(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch)
    argv = _command(tmp_path)
    assert main(argv) == 0
    data = json.loads(capsys.readouterr().out)["data"]
    calls.clear()

    def invalid(outcome):
        raise ValueError("Result 身份与原执行不一致")

    monkeypatch.setattr(workspace_flow, "_validate_result", invalid)
    assert main(_continuation(argv, data)) == 1
    assert "身份" in json.loads(capsys.readouterr().out)["message"]
    assert calls == []


def _published_result_execution(monkeypatch, tmp_path):
    from research_pipeline.runtime.diagnostics import write_finalize_status
    from test_result_bundle import _finalize

    argv = _command(tmp_path)
    workspace = tmp_path / "workspace"
    allocated = allocate_execution(workspace, clock="2024-01-09T00:00:00+08:00", root_seed=1701)
    execution_root = Path(allocated["execution_path"])
    _, _, _, bundle, directory, reference = _finalize(execution_root)
    write_finalize_status(execution_root / "run", status="pending")
    write_finalize_status(
        execution_root / "run", status="succeeded", result_published=True,
        result_id=bundle.result_id, result_directory=str(directory),
    )
    calls, _ = _install_services(monkeypatch)

    def unexpected_resume(**kwargs):
        pytest.fail("已发布 Result 接续不得恢复研究或再次消费 holdout")

    monkeypatch.setattr(workspace_flow, "resume_workspace_execution", unexpected_resume)
    return argv + ["--execution-id", allocated["execution_id"]], workspace, execution_root, bundle, calls


def test_published_result_recovers_without_navigation_pointer_or_runtime_resume(monkeypatch, tmp_path, capsys):
    argv, workspace, execution_root, bundle, calls = _published_result_execution(monkeypatch, tmp_path)
    assert not (execution_root / "continuation.json").exists()
    assert not (execution_root / "completion.json").exists()
    assert inspect_workspace(workspace)["executions"][0]["status"] == "allocated"
    assert main(argv) == 0
    resumed = json.loads(capsys.readouterr().out)["data"]
    assert calls == ["report"]
    assert resumed["execution_id"] == execution_root.name
    completion = json.loads((execution_root / "completion.json").read_text(encoding="utf-8"))
    item = inspect_workspace(workspace)["executions"][0]
    for facts in (completion, item):
        assert facts["status"] == "result_finalized"
        assert facts["run_id"] == facts["runtime_run_id"] == bundle.run_id
        assert facts["result_id"] == bundle.result_id
        assert facts["package_plan_hash"] == bundle.plan_hash
    Path(resumed["report_path"]).write_text("研究报告", encoding="utf-8")
    assert export_dashboard_manifest(workspace)["entry_count"] == 1
    completion_bytes = (execution_root / "completion.json").read_bytes()
    index_bytes = (workspace / ".research/index.json").read_bytes()
    calls.clear()
    assert main(argv) == 0
    capsys.readouterr()
    assert calls == []
    assert (execution_root / "completion.json").read_bytes() == completion_bytes
    assert (workspace / ".research/index.json").read_bytes() == index_bytes
    assert len(inspect_workspace(workspace)["executions"]) == 1
    assert export_dashboard_manifest(workspace)["entry_count"] == 1


def test_published_result_repairs_index_after_completion_write_interruption(monkeypatch, tmp_path, capsys):
    import research_pipeline.workspace as workspace_module
    from research_pipeline.runtime.diagnostics import read_finalize_status

    argv, workspace, execution_root, bundle, calls = _published_result_execution(monkeypatch, tmp_path)
    directory = read_finalize_status(execution_root / "run")["result_directory"]
    replace = workspace_module._atomic_replace_text
    index_path = workspace / ".research/index.json"
    index_before = index_path.read_bytes()

    def interrupt_index(path, content):
        if path == index_path:
            raise OSError("索引写入中断")
        replace(path, content)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(workspace_module, "_atomic_replace_text", interrupt_index)
        with pytest.raises(OSError, match="索引写入中断"):
            workspace_module.record_workspace_result_completion(
                workspace, execution_id=execution_root.name,
                result_id=bundle.result_id, result_directory=directory,
            )
    completion_before = (execution_root / "completion.json").read_bytes()
    assert index_path.read_bytes() == index_before
    assert main(argv) == 0
    capsys.readouterr()
    assert calls == ["report"]
    assert (execution_root / "completion.json").read_bytes() == completion_before
    assert inspect_workspace(workspace)["executions"][0]["runtime_run_id"] == bundle.run_id
    assert inspect_workspace(workspace)["executions"][0]["status"] == "result_finalized"


@pytest.mark.parametrize("projection", ["completion", "index"])
@pytest.mark.parametrize("key", ["run_id", "runtime_run_id", "result_id", "package_plan_hash"])
def test_published_result_rejects_recorded_identity_conflict(monkeypatch, tmp_path, capsys, projection, key):
    import research_pipeline.workspace as workspace_module

    argv, workspace, execution_root, bundle, calls = _published_result_execution(monkeypatch, tmp_path)
    completion_path = execution_root / "completion.json"
    index_path = workspace / ".research/index.json"
    if projection == "completion":
        completion_path.write_text(json.dumps({
            "execution_id": execution_root.name, "status": "result_finalized", key: "d" * 64,
        }), encoding="utf-8")
    else:
        index = json.loads(index_path.read_text(encoding="utf-8"))
        index["executions"][0][key] = "d" * 64
        index["index_hash"] = workspace_module._payload_hash(index, omit={"index_hash"})
        index_path.write_text(json.dumps(index), encoding="utf-8")
    before_index = index_path.read_bytes()
    before_completion = completion_path.read_bytes() if completion_path.exists() else None
    assert main(argv) == 1
    assert "不可变身份发生漂移" in json.loads(capsys.readouterr().out)["message"]
    assert calls == []
    assert index_path.read_bytes() == before_index
    assert (completion_path.read_bytes() if completion_path.exists() else None) == before_completion
    assert not (execution_root / "verification/result.json").exists()
    assert not (execution_root / "report.md").exists()


def test_published_result_requires_formal_controls_before_recording_completion(monkeypatch, tmp_path, capsys):
    from research_pipeline.results import RESULT_COMMITTED_NAME
    from research_pipeline.runtime.diagnostics import read_finalize_status

    argv, workspace, execution_root, bundle, calls = _published_result_execution(monkeypatch, tmp_path)
    directory = Path(read_finalize_status(execution_root / "run")["result_directory"])
    # namespace 正确但提交标记缺失的目录不能成为完成依据。
    (directory / RESULT_COMMITTED_NAME).unlink()
    assert main(argv) == 1
    capsys.readouterr()
    assert calls == []
    assert not (execution_root / "completion.json").exists()
    assert inspect_workspace(workspace)["executions"][0]["status"] == "allocated"


def test_admitted_plan_before_first_worker_uses_original_execution(monkeypatch, tmp_path, capsys):
    from research_pipeline.application import research_plan_store
    calls, _ = _install_services(monkeypatch, fail="run")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    calls, _ = _install_services(monkeypatch)
    _stub_result_controls(monkeypatch)
    plans = []
    monkeypatch.setattr(research_plan_store, "load_operator_graph_research_plan", lambda *, target: plans.append(target))
    assert main(_continuation(argv, data)) == 0
    resumed = json.loads(capsys.readouterr().out)["data"]
    assert calls == ["run", "report"]
    assert plans == [data["plan_directory"]]
    assert resumed["execution_id"] == data["execution_id"]


def test_nonempty_run_without_invocation_never_starts_again(monkeypatch, tmp_path, capsys):
    calls, _ = _install_services(monkeypatch, fail="run")
    argv = _command(tmp_path)
    assert main(argv) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    (Path(data["execution_root"]) / "run/holdout-ledger.json").write_text("consumed", encoding="utf-8")
    calls.clear()
    assert main(_continuation(argv, data)) == 1
    capsys.readouterr()
    assert calls == []


def test_execute_with_source_archive_root_clears_archive_on_report_and_continues_without_catalog_lock(monkeypatch, tmp_path, capsys):
    calls, arguments = _install_services(monkeypatch, fail="report")
    archive = tmp_path / "archive"
    archive.mkdir()
    argv = [*_command(tmp_path), "--source-archive-root", str(archive)]
    assert main(argv) == 1
    first = json.loads(capsys.readouterr().out)["data"]
    assert arguments["report"]["source_archive_root"] is None
    assert arguments["report"]["package"] is None

    # 再次在 report 阶段失败时，--execution-id 接续无需传 --catalog-lock 且保留 report --result 建议。
    _stub_result_controls(monkeypatch)
    resume_argv = ["workspace", "execute", "--workspace", str(tmp_path / "workspace"),
                   "--execution-id", first["execution_id"], "--json"]
    assert main(resume_argv) == 1
    second_fail = json.loads(capsys.readouterr().out)["data"]
    assert second_fail["failed_stage"] == "report"
    assert "report" in second_fail["next_command_argv"]

    calls, arguments = _install_services(monkeypatch)
    _stub_result_controls(monkeypatch)
    assert main(resume_argv) == 0
    done = json.loads(capsys.readouterr().out)["data"]
    assert calls == ["report"]
    assert arguments["report"]["source_archive_root"] is None
    assert done["status"] == "succeeded"


def test_dashboard_exports_after_archiving_run_directory(monkeypatch, tmp_path, capsys):
    from research_pipeline.platform.immutable_files import remove_tree

    argv, workspace, execution_root, bundle, calls = _published_result_execution(monkeypatch, tmp_path)
    assert main(argv) == 0
    resumed = json.loads(capsys.readouterr().out)["data"]
    Path(resumed["report_path"]).write_text("研究报告", encoding="utf-8")
    remove_tree(execution_root / "run")
    manifest = export_dashboard_manifest(workspace)
    assert manifest["entry_count"] == 1

    # 若 result-finalize.json 明确为未发布（即使 results 目录还在），也不应回退误收；
    # 若 result_store 目录缺失，也应安全跳过并在无可用结果时抛出 WorkspaceError。
    from research_pipeline.runtime.diagnostics import FINALIZE_STATUS_VERSION
    (execution_root / "run").mkdir(parents=True, exist_ok=True)
    (execution_root / "run" / "result-finalize.json").write_text(
        json.dumps({
            "contract_version": FINALIZE_STATUS_VERSION,
            "status": "failed",
            "result_id": None,
            "result_directory": None,
            "result_published": False,
            "error": {"error_code": "finalize_failed", "exception_type": "RuntimeError", "message": "failed"},
        }),
        encoding="utf-8",
    )
    from research_pipeline.workspace import WorkspaceError
    with pytest.raises(WorkspaceError):
        export_dashboard_manifest(workspace)

    remove_tree(execution_root / "run")
    remove_tree(execution_root / "results")
    with pytest.raises(WorkspaceError):
        export_dashboard_manifest(workspace)
