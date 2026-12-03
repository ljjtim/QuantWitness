"""输入保存意图随正式调用冻结，直接来源保留真实身份。"""
from types import SimpleNamespace

import pytest

from research_pipeline.application import research_run
from research_pipeline.application.workspace_flow import normalize_runtime_options, workspace_arguments
from research_pipeline.results.contracts import ResultInputRevision, ResultSourceRevision


def test_source_revision_roundtrip_without_snapshot_identity():
    revision = ResultSourceRevision("prices", "1" * 64, "2" * 64, "3" * 64, "4" * 64)
    payload = revision.to_dict()
    assert "physical_snapshot_id" not in payload
    assert "manifest_hash" not in payload
    assert ResultInputRevision.from_dict(payload) == revision


def test_persist_input_invocation_restores_and_rejects_change(tmp_path):
    root = tmp_path / "run"
    args = SimpleNamespace(plan=str(tmp_path / "plan"), data_db=str(tmp_path / "unused.duckdb"), source_db=[],
        artifact_root=str(tmp_path / "artifacts"), run_root=str(root), result_store=str(tmp_path / "results"),
        mode="deterministic_serial", workers=1, root_seed=7, clock="2026-10-31T00:00:00+08:00",
        resource_state_dir=str(tmp_path / "resources"), resource_memory_bytes=8*1024**3, resource_cpu_slots=4,
        resource_scratch_bytes=32*1024**3, resource_process_slots=6, resource_timeout_seconds=7200,
        resource_stale_seconds=30.0, persist_inputs=True)
    research_run._write_or_verify_runtime_invocation(root, args)
    assert research_run._load_operator_invocation(root).persist_inputs is True
    reuse = SimpleNamespace(reuse_run_root=[str(root)], persist_inputs=True)
    research_run._validate_input_storage_reuse(reuse)
    reuse.persist_inputs = False
    with pytest.raises(ValueError, match="保存方式"):
        research_run._validate_input_storage_reuse(reuse)
    args.persist_inputs = False
    with pytest.raises(ValueError, match="首次调用不一致"):
        research_run._write_or_verify_runtime_invocation(root, args)


def test_workspace_persistence_option_is_explicit_boolean():
    assert workspace_arguments().persist_inputs is False
    assert normalize_runtime_options({"persist_inputs": True})["persist_inputs"] is True
    assert normalize_runtime_options({"persist_inputs": False})["persist_inputs"] is False
    with pytest.raises(ValueError, match="布尔"):
        normalize_runtime_options({"persist_inputs": "false"})


@pytest.mark.parametrize("argv", [
    ["run", "--plan", "plan", "--artifact-root", "artifacts", "--run-root", "run", "--result-store", "results", "--clock", "2026-10-31T00:00:00+08:00", "--root-seed", "0"],
    ["workspace", "run", "--workspace", "work", "--execution", "exec", "--plan", "plan", "--clock", "2026-10-31T00:00:00+08:00", "--root-seed", "0"],
    ["workspace", "execute", "--workspace", "work", "--catalog-lock", "catalog"],
])
def test_all_run_commands_default_direct_and_allow_explicit_save(argv):
    from research_pipeline.cli.parser import build_parser
    parser = build_parser()
    assert parser.parse_args(argv).persist_inputs is False
    assert parser.parse_args([*argv, "--persist-inputs"]).persist_inputs is True


def test_supervisor_accepts_direct_consumption_without_parquet_footer(monkeypatch):
    import pyarrow.parquet as pq
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    from research_pipeline.runtime.errors import RuntimeIntegrityError
    monkeypatch.setattr(pq, "read_metadata", lambda *args: pytest.fail("直接来源没有Parquet副本"))
    descriptor = {"source_kind": "direct", "source_identity": "a", "schema_hash": "b",
                  "admission": {"field_ids": ["close"]}}
    item = SimpleNamespace(artifact=SimpleNamespace(name="bars"), request_tables={"prices": descriptor})
    trace = {"bars": {"prices": {"source_identity": "a", "schema_hash": "b", "columns": ["close"], "row_count": 2}}}
    ProjectNodeRunner._verify_project_request_consumption((item,), trace, {"prices_request_id": "prices"})
    trace["bars"]["prices"]["row_count"] = -1
    with pytest.raises(RuntimeIntegrityError, match="行数"):
        ProjectNodeRunner._verify_project_request_consumption((item,), trace, {"prices_request_id": "prices"})
