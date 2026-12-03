"""封存来源的公共参数与恢复身份。"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from research_pipeline.data_plane import SnapshotIntegrityError

from research_pipeline.application import research_run
from research_pipeline.cli.parser import build_parser
from research_pipeline.workspace import initialize_workspace, allocate_execution, run_workspace_execution


def _arguments(tmp_path):
    return build_parser().parse_args([
        "run", "--plan", str(tmp_path / "plan"),
        "--input-snapshot-manifest", str(tmp_path / "inputs.json"),
        "--artifact-root", str(tmp_path / "artifacts"),
        "--run-root", str(tmp_path / "run"),
        "--result-store", str(tmp_path / "results"),
        "--clock", "2026-10-01T00:00:00+08:00", "--root-seed", "7",
        "--workers", "1",
    ])


def test_archive_invocation_roundtrip_without_database(tmp_path):
    args = _arguments(tmp_path)
    research_run._require_data_run_arguments(args)
    research_run._write_or_verify_runtime_invocation(Path(args.run_root), args)
    loaded = research_run._load_operator_invocation(args.run_root)
    assert loaded.data_db is None
    assert loaded.source_db == []
    assert loaded.input_snapshot_manifest == str((tmp_path / "inputs.json").resolve())
    assert loaded.runtime_resume is True
    research_run._write_or_verify_runtime_invocation(Path(args.run_root), loaded)
    loaded.input_snapshot_manifest = str(tmp_path / "changed.json")
    with pytest.raises(ValueError, match="首次调用不一致"):
        research_run._write_or_verify_runtime_invocation(Path(args.run_root), loaded)


@pytest.mark.parametrize("binding", [{"data_db": "data.duckdb"}, {"source_db": ["source=data.duckdb"]}])
def test_archive_and_database_sources_are_exclusive(tmp_path, binding):
    args = _arguments(tmp_path)
    for key, value in binding.items():
        setattr(args, key, value)
    with pytest.raises(ValueError, match="互斥"):
        research_run._require_data_run_arguments(args)


def test_workspace_forwards_archive_without_database_path(tmp_path):
    root = tmp_path / "workspace"
    initialize_workspace(root)
    clock = "2026-10-01T00:00:00+08:00"
    execution = allocate_execution(root, clock=clock, root_seed=7)
    seen = {}

    def handler(args):
        seen.update(vars(args))
        return {"status": "data_succeeded"}

    run_workspace_execution(
        root, execution_id=execution["execution_id"], plan=tmp_path / "plan",
        data_db=None, clock=clock, root_seed=7,
        input_snapshot_manifest=str(tmp_path / "inputs.json"), handler=handler,
    )
    assert seen["data_db"] is None
    assert seen["input_snapshot_manifest"] == str(tmp_path / "inputs.json")


def test_admission_and_workspace_accept_archive_option():
    parser = build_parser()
    for arguments in (
        ["package", "admit", "--package", "p", "--input-snapshot-manifest", "inputs.json"],
        ["workspace", "execute", "--workspace", "w", "--catalog-lock", "lock", "--input-snapshot-manifest", "inputs.json"],
    ):
        args = parser.parse_args(arguments)
        assert args.data_db is None
        assert args.input_snapshot_manifest == "inputs.json"


def test_archive_cli_runs_real_observation_and_reports_result(tmp_path, monkeypatch):
    import duckdb
    import sqlite3
    from test_archived_inputs import build_archived_observation_fixture
    from research_pipeline.application.research_plan import admit_package
    from research_pipeline.application.result_delivery import _execute as result_execute

    def forbidden(*args, **kwargs):
        raise AssertionError("封存主链验收不得连接数据库")

    monkeypatch.setattr(duckdb, "connect", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    paths = build_archived_observation_fixture(tmp_path / "fixture")
    parser = build_parser()
    args = parser.parse_args([
        "package", "admit", "--package", str(paths["package"]),
        "--catalog-lock", str(paths["catalog_lock"]),
        "--input-snapshot-manifest", str(paths["input_snapshot_manifest"]),
        "--output", str(tmp_path / "plan"),
    ])
    admitted = admit_package(args)
    assert admitted["node_resources"]
    assert all(set(item) == {"node_id", "resource_budget"} for item in admitted["node_resources"])
    assert all(item["resource_budget"]["memory_bytes"] > 0 for item in admitted["node_resources"])
    assert admitted["database_opened"] is False
    assert "database_unchanged" not in admitted
    run = _arguments(tmp_path)
    run.input_snapshot_manifest = str(paths["input_snapshot_manifest"])
    run.clock, run.root_seed = paths["clock"], paths["root_seed"]
    result = research_run._execute(run)
    assert result["status"] == "result_finalized"
    assert result["database_opened"] is False
    assert "database_unchanged" not in result
    report = result_execute(parser.parse_args([
        "report", "--result", result["result_directory"], "--result-store", run.result_store,
        "--output", str(tmp_path / "report.md"), "--json",
    ]))
    assert report["result_id"] == result["result_id"]
    assert report["claim_level"] == "research_observation"
    assert Path(report["output"]).is_file()
    assert "verification_status" not in report
    frozen = json.loads((tmp_path / "plan/research-plan.json").read_text(encoding="utf-8"))
    assert frozen["contract_version"] == "research-cli-operator-graph-plan-v10"
    assert frozen["input_snapshot_manifest"]["requests"]["input"]["original_plan"]
    research_run._validate_frozen_input_source(run, frozen)
    source_file = next((tmp_path / "fixture/inputs").rglob("*.parquet"))
    original_bytes = source_file.read_bytes()
    source_file.write_bytes(b"changed")
    with pytest.raises(SnapshotIntegrityError, match="sha256|校验|大小|size|Parquet|文件"):
        research_run.resume_operator_graph(run_root=run.run_root)
    source_file.write_bytes(original_bytes)
    changed = json.loads(paths["input_snapshot_manifest"].read_text(encoding="utf-8"))
    changed["requests"]["input"]["binding_id"] = "another-binding"
    paths["input_snapshot_manifest"].write_text(json.dumps(changed), encoding="utf-8")
    with pytest.raises(ValueError, match="封存输入清单与准入计划不一致"):
        research_run.resume_operator_graph(run_root=run.run_root)


def test_workspace_rejects_archive_overlap_before_allocate(tmp_path, monkeypatch):
    from test_archived_inputs import build_archived_observation_fixture
    from research_pipeline.application import workspace_flow
    from research_pipeline.workspace import load_workspace

    paths = build_archived_observation_fixture(tmp_path / "fixture")
    workspace = tmp_path / "workspace"
    initialize_workspace(workspace, from_package=paths["package"])
    manifest = json.loads(paths["input_snapshot_manifest"].read_text(encoding="utf-8"))
    manifest["requests"]["input"]["root"] = str(tmp_path)
    paths["input_snapshot_manifest"].write_text(json.dumps(manifest), encoding="utf-8")
    config = load_workspace(workspace)
    before = (config.generated_root / "index.json").read_bytes()

    def forbidden(*args, **kwargs):
        pytest.fail("来源根重叠时不得分配 execution")

    monkeypatch.setattr(workspace_flow, "allocate_execution", forbidden)
    args = build_parser().parse_args([
        "workspace", "execute", "--workspace", str(workspace),
        "--catalog-lock", str(paths["catalog_lock"]),
        "--input-snapshot-manifest", str(paths["input_snapshot_manifest"]),
    ])
    with pytest.raises(SnapshotIntegrityError, match="路径角色冲突"):
        workspace_flow.execute_workspace(args)
    assert (config.generated_root / "index.json").read_bytes() == before


@pytest.mark.parametrize("minute_root", [None, "other-minute-root"])
def test_cached_minute_run_still_requires_frozen_root(tmp_path, minute_root):
    from test_archived_inputs import _minute_case
    from research_pipeline.data_plane.archived_inputs import load_archived_input_manifest

    _, _, source, _, _ = _minute_case(tmp_path)
    manifest_file = tmp_path / "inputs.json"
    manifest_file.write_text(json.dumps(source), encoding="utf-8")
    frozen = load_archived_input_manifest(manifest_file)
    args = SimpleNamespace(input_snapshot_manifest=str(manifest_file), minute_data_root=minute_root)
    with pytest.raises(ValueError, match="冻结分钟来源一致"):
        research_run._validate_frozen_input_source(args, {"input_snapshot_manifest": frozen})


@pytest.mark.parametrize("version", range(10, 16))
def test_retired_invocation_is_rejected_without_rewriting_history(tmp_path, version):
    from research_pipeline.platform import typed_canonical_hash
    args = _arguments(tmp_path)
    root = Path(args.run_root)
    research_run._write_or_verify_runtime_invocation(root, args)
    path = root / "operator-dag-invocation.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload.pop("invocation_hash")
    payload["contract_version"] = f"research-operator-dag-invocation-v{version}"
    payload["handoff_out"] = str((tmp_path / "historical-handoff.json").resolve())
    if version < 14:
        payload.pop("input_snapshot_manifest")
        payload["data_db"] = str((tmp_path / "historical.duckdb").resolve())
    if version == 10:
        payload.pop("reuse_run_roots")
    if version in {12, 15}:
        payload["reuse_failed_run_root"] = str((tmp_path / "failed-run").resolve())
    if version in {13, 15}:
        payload["required_reused_nodes"] = ["feature"]
    if version == 13:
        payload["reuse_run_roots"] = [str((tmp_path / "completed-run").resolve())]
    path.write_text(json.dumps({**payload, "invocation_hash": typed_canonical_hash(payload)}), encoding="utf-8")
    original = path.read_bytes()
    with pytest.raises(ValueError, match="invocation 版本、路径或 hash 无效"):
        research_run._load_operator_invocation(root)
    assert path.read_bytes() == original
    assert not Path(payload["handoff_out"]).exists()


def test_run_parser_does_not_require_or_advertise_handoff(tmp_path, capsys):
    args = _arguments(tmp_path)
    assert args.handoff_out is None
    with pytest.raises(SystemExit) as captured:
        build_parser().parse_args(["run", "--help"])
    assert captured.value.code == 0
    assert "handoff" not in capsys.readouterr().out
