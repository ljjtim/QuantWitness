"""应用编排使用正式归档与 Result，保持恢复身份和同次包读取。"""
import ast
import json
from pathlib import Path

import pytest

from research_pipeline.application import workspace_flow
from research_pipeline.packages import store as package_store
from research_pipeline.workspace import initialize_workspace


def test_application_and_workspace_do_not_import_cli():
    source = Path(__file__).resolve().parents[1] / "src/research_pipeline"
    files = list((source / "application").glob("*.py")) + [source / "workspace.py"]
    integration = source.parents[1] / "integrations/rdagent/src/quantwitness_rdagent"
    files += [integration / "package_execution.py", integration / "worker.py"]
    for path in files:
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            elif isinstance(node, ast.Import):
                names = [name.name for name in node.names]
            else:
                continue
            assert all("cli" not in name.split(".") for name in names), str(path)


def test_real_workspace_reads_four_yaml_and_recovers_original_execution(tmp_path, monkeypatch):
    from test_archived_inputs import build_archived_observation_fixture
    from research_pipeline.results import ResultAssembler
    paths = build_archived_observation_fixture(tmp_path / "fixture")
    workspace = tmp_path / "workspace"
    initialize_workspace(workspace, from_package=paths["package"])
    parsed = []
    original_yaml = package_store._load_yaml

    def load_yaml(root, relative_path, *, documents=None):
        if documents is None and root == (workspace / "package").resolve():
            parsed.append(relative_path)
        return original_yaml(root, relative_path, documents=documents)

    monkeypatch.setattr(package_store, "_load_yaml", load_yaml)
    original_finalize = ResultAssembler.finalize
    calls = []

    def finalize(self, *args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise OSError("正式 Result 发布前中断")
        return original_finalize(self, *args, **kwargs)

    monkeypatch.setattr(ResultAssembler, "finalize", finalize)
    args = workspace_flow.workspace_arguments(
        workspace=str(workspace), catalog_lock=str(paths["catalog_lock"]),
        input_snapshot_manifest=str(paths["input_snapshot_manifest"]),
    )
    with pytest.raises(OSError, match="发布前中断") as captured:
        workspace_flow.execute_workspace(args)
    assert parsed == list(package_store.PACKAGE_FILES)
    outcome = captured.value.failure_payload
    execution = Path(outcome["execution_root"])
    frozen = (execution / "run/operator-dag-invocation.json").read_bytes()
    invocation = json.loads(frozen)
    assert invocation["contract_version"] == "research-operator-dag-invocation-v17"
    assert "handoff_out" not in invocation
    checkpoints = {path: path.read_bytes() for path in (execution / "run/checkpoints").rglob("COMMITTED")}
    args.execution_id = outcome["execution_id"]
    resumed = workspace_flow.execute_workspace(args)
    assert resumed["status"] == "succeeded"
    assert "verification_status" not in resumed
    assert resumed["execution_id"] == outcome["execution_id"]
    assert parsed == list(package_store.PACKAGE_FILES)
    assert (execution / "run/operator-dag-invocation.json").read_bytes() == frozen
    assert all(path.read_bytes() == contents for path, contents in checkpoints.items())
    assert len(list((workspace / ".research/executions").iterdir())) == 1
    assert (execution / "completion.json").is_file()
    assert Path(resumed["report_path"]).is_file()


def test_standalone_cli_lint_reads_four_yaml_per_command(tmp_path, monkeypatch, capsys):
    from test_archived_inputs import build_archived_observation_fixture
    from research_pipeline.cli import main
    paths = build_archived_observation_fixture(tmp_path / "fixture")
    parsed = []
    original_yaml = package_store._load_yaml

    def load_yaml(root, relative_path, *, documents=None):
        if documents is None and root == paths["package"].resolve():
            parsed.append(relative_path)
        return original_yaml(root, relative_path, documents=documents)

    monkeypatch.setattr(package_store, "_load_yaml", load_yaml)
    arguments = ["package", "lint", "--package", str(paths["package"]),
        "--catalog-lock", str(paths["catalog_lock"]), "--json"]
    assert main(arguments) == 0
    assert json.loads(capsys.readouterr().out)["data"]["status"] == "linted"
    assert parsed == list(package_store.PACKAGE_FILES)
    assert main(arguments) == 0
    capsys.readouterr()
    assert parsed == list(package_store.PACKAGE_FILES) * 2
