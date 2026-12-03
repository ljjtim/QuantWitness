"""正式run默认参数穿过真实Workspace，止于资源校验，不执行研究。"""
from pathlib import Path
import pytest
from quantwitness_rdagent.worker import runtime_options
from research_pipeline.workspace import initialize_workspace, allocate_execution, run_workspace_execution
from research_pipeline.application.research_run import _validate_resource_governance_arguments


@pytest.mark.parametrize("explicit_stale,expected", [(None, 30.0), (75.0, 75.0)])
def test_shared_resource_defaults_reach_workspace_handler(tmp_path, explicit_stale, expected):
    workspace = tmp_path / "workspace"
    clock = "2026-10-02T00:00:00+08:00"
    initialize_workspace(workspace, workspace_id="rd-resource-defaults")
    allocation = allocate_execution(workspace, clock=clock, root_seed=7, label="candidate-0000")
    execution = Path(allocation["execution_path"])
    supplied = {"resource_state_dir": str(tmp_path / "resource-state"), "resource_process_slots": 8,
                "resource_timeout_seconds": 300, "resource_memory_bytes": 12 * 1024**3,
                "resource_cpu_slots": 4, "resource_scratch_bytes": 64 * 1024**3, "workers": 1}
    if explicit_stale is not None:
        supplied["resource_stale_seconds"] = explicit_stale
    original = dict(supplied)
    options = runtime_options(supplied, plan=execution / "plan", execution=execution, clock=clock)
    received = []
    def handler(args):
        assert args.data_db is None
        assert args.resource_stale_seconds == expected
        assert args.resource_process_slots == 8
        assert args.resource_timeout_seconds == 300
        assert args.resource_state_dir == supplied["resource_state_dir"]
        assert args.mode == "deterministic_serial"
        assert args.workers == 1
        assert args.require_reused_node == []
        assert args.input_snapshot_manifest == "frozen-inputs.json"
        capacity = _validate_resource_governance_arguments(args)
        assert capacity.cpu_slots == 4
        received.append(args)
        return {"status": "parameters_validated"}
    result = run_workspace_execution(workspace, execution_id=allocation["execution_id"],
        plan=execution / "plan", data_db=None, clock=clock, root_seed=7,
        input_snapshot_manifest="frozen-inputs.json", handler=handler, **options)
    assert result["status"] == "parameters_validated" and len(received) == 1
    assert supplied == original
    assert not (execution / "run/events.jsonl").exists()
    assert not (tmp_path / "resource-state").exists()


def test_runtime_options_cannot_replace_frozen_input(tmp_path):
    with pytest.raises(ValueError, match="冻结来源"):
        runtime_options({"input_snapshot_manifest": "other.json"}, plan=tmp_path / "plan",
                        execution=tmp_path, clock="2026-10-02T00:00:00+08:00")
