"""未发布Result的失败组装可恢复，成功节点及holdout不重新执行。"""
from argparse import Namespace
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from research_pipeline.application import research_run, runtime_lifecycle
from research_pipeline.platform import canonical_json
from research_pipeline.runtime import EventStore, RuntimeIntegrityError, RuntimeNodeValue
from research_pipeline.runtime.diagnostics import read_finalize_status, write_finalize_status
from test_generic_lifecycle import _patched_runtime_adapters
from test_runtime_recovery_diagnostics import _dag, _service


@pytest.fixture
def completed(tmp_path):
    root = tmp_path / "run"
    dag, service = _dag(), _service()
    calls = []
    def action(context):
        calls.append(context.node.node_id)
        return RuntimeNodeValue.inline(name="admission", artifact_type=context.node.output_types[0][1], content=b"admitted")
    kwargs = dict(dag=dag, environment=None, run_root=root, project_id="fixture", root_seed=7,
                  fixed_clock="2026-08-30T00:00:00+08:00")
    with _patched_runtime_adapters(dag, action):
        result = service.execute(**kwargs)
    return root, dag, service, kwargs, result, calls


def _failed(root, *, published=False):
    write_finalize_status(root, status="pending")
    write_finalize_status(root, status="failed", result_published=published,
        result_id="result-1" if published else None,
        result_directory=str(root / "result-1") if published else None,
        error={"error_code": "result_finalize_failed", "exception_type": "OSError", "message": "组装输出暂不可写"})


def _checkpoint_files(root):
    return {str(p.relative_to(root)): (p.read_bytes(), p.stat().st_mtime_ns)
            for p in (root / "checkpoints").rglob("*") if p.is_file()}


def test_public_resume_only_finalizes_and_preserves_successful_checkpoints(completed, tmp_path, monkeypatch):
    root, dag, service, kwargs, record, calls = completed
    _failed(root)
    original_events = EventStore(root).events_path.read_bytes()
    checkpoints = _checkpoint_files(root)
    # 冻结的holdout文件是恢复期间不可更改的既有状态。
    ledger = root / "holdout-terminal.json"
    ledger.write_text('{"status":"committed"}', encoding="utf-8")
    frozen_ledger = (ledger.read_bytes(), ledger.stat().st_mtime_ns)
    args = SimpleNamespace(run_root=str(root), result_store=str(tmp_path / "results"), runtime_resume=True)
    manifest = dict(package_id="fixture", package_hash="a" * 64, package_plan_hash="b" * 64,
                    dag_hash=dag.dag_id, claim_contract={"max_claim_level": "research_observation"},
                    effective_claim_level="research_observation", consumed_request_ids=[], input_claim_ceilings={},
                    result_spec={}, metric_proofs=[])
    assembled = []
    class Assembler:
        def __init__(self, _root): pass
        def finalize(self, **values):
            assembled.append(values)
            bundle = SimpleNamespace(result_id="result-1", verification=SimpleNamespace(policy_id="policy"))
            directory = tmp_path / "results/result-1"
            values["published_hook"](bundle, directory)
            return bundle, directory, None
    monkeypatch.setattr(research_run, "ResultAssembler", Assembler)
    monkeypatch.setattr(research_run.ResultSpec, "from_dict", lambda _: object())
    monkeypatch.setattr(research_run, "_runtime_data_bundle", lambda *_: {"references": {}})
    monkeypatch.setattr(research_run, "_load_operator_invocation", lambda _: args)
    def execute(saved):
        resumed = service.execute(**kwargs, resume=True)
        return research_run._finalize_operator_graph_result(args=saved, manifest=manifest, admitted={},
            runtime_result=resumed, implementation_manifest_hash="d" * 64, database=None, database_probe=None,
            source_databases={}, source_database_probes={})
    monkeypatch.setattr(research_run, "_execute_operator_graph", execute)
    def forbid(_): raise AssertionError("成功节点不得重算")
    with _patched_runtime_adapters(dag, forbid):
        result = runtime_lifecycle._execute(Namespace(command="resume", run_root=str(root), node=None))
    assert result["status"] == "result_finalized"
    assert calls == ["admission"] and len(assembled) == 1
    assert _checkpoint_files(root) == checkpoints
    assert (ledger.read_bytes(), ledger.stat().st_mtime_ns) == frozen_ledger
    assert EventStore(root).events_path.read_bytes().startswith(original_events)
    events = [e for e in EventStore(root).read_events() if e.payload.get("diagnostic_type") == "result_finalize_attempt"]
    assert [e.payload["finalize"]["status"] for e in events] == ["pending", "failed", "pending", "succeeded"]
    assert events[2].payload["previous"]["error"]["message"] == "组装输出暂不可写"
    assert events[0].attempt_id == events[1].attempt_id
    assert events[2].attempt_id == events[3].attempt_id
    assert events[0].attempt_id != events[2].attempt_id
    assert read_finalize_status(root)["status"] == "succeeded"
    updated = json.loads((root / "operator-dag-run.json").read_text(encoding="utf-8"))
    assert updated["event_chain_head"] == EventStore(root).replay().chain_head


@pytest.mark.parametrize("mutation", ["clock", "dag", "checkpoint", "audit"])
def test_finalize_resume_rejects_identity_or_checkpoint_drift(completed, mutation):
    root, dag, service, kwargs, record, calls = completed
    _failed(root)
    before = EventStore(root).events_path.read_bytes()
    if mutation == "clock": kwargs["fixed_clock"] = "2026-08-31T00:00:00+08:00"
    elif mutation == "dag": kwargs["dag"] = _dag(configuration_hash="e" * 64)
    elif mutation == "audit":
        from research_pipeline.runtime import AuditEnvironmentManifest, RuntimeExecutionService
        service = RuntimeExecutionService(
            audit_environment=AuditEnvironmentManifest.capture(
                build_artifact_digest="c" * 64, dependency_distribution_digests={"numpy": "b" * 64}),
            numerical_backend_names=("numpy",),
        )
    else:
        next((root / "checkpoints").rglob("COMMITTED")).unlink()
    def forbid(_): raise AssertionError("失效checkpoint不得执行节点")
    with _patched_runtime_adapters(dag, forbid), pytest.raises(RuntimeIntegrityError):
        service.execute(**kwargs, resume=True)
    assert EventStore(root).events_path.read_bytes() == before
    assert read_finalize_status(root)["status"] == "failed"


def test_changed_plan_cannot_replace_saved_research_identity(tmp_path):
    original = {"plan_hash": "a" * 64, "package_hash": "b" * 64}
    path = tmp_path / "research.identity.json"
    path.write_text(canonical_json(original), encoding="utf-8")
    before = path.read_bytes()
    research_run._require_original_research_identity(tmp_path, {"research_identity": original})
    with pytest.raises(ValueError, match="身份"):
        research_run._require_original_research_identity(tmp_path, {"research_identity": {**original, "plan_hash": "c" * 64}})
    assert path.read_bytes() == before


@pytest.mark.parametrize("published", [False, True])
def test_inspect_selects_resume_only_for_unpublished_result(completed, published):
    root, dag, *_ = completed
    _failed(root, published=published)
    status = read_finalize_status(root)
    nodes = {"admission": {"status": "succeeded", "checkpoint": {"status": "reusable"}}}
    action, _, command = runtime_lifecycle._recommend_action(root=root, dag=dag, run_status="succeeded",
        nodes=nodes, finalize=status, identity_issue=None, result_store=str(root / "results"))
    assert action == ("report" if published else "resume")
    assert str(root) in command
    if not published:
        action, _, _ = runtime_lifecycle._recommend_action(root=root, dag=dag, run_status="succeeded",
            nodes=nodes, finalize=status, identity_issue={"message": "drift"}, result_store=None)
        assert action == "readmit-new-run"


def test_published_finalize_is_not_reopened(completed):
    root, *_ = completed
    _failed(root, published=True)
    before = EventStore(root).events_path.read_bytes()
    with pytest.raises(RuntimeIntegrityError, match="终态不可覆盖"):
        write_finalize_status(root, status="pending", retry_failed=True)
    assert EventStore(root).events_path.read_bytes() == before


def test_second_failure_keeps_each_attempt_in_event_history(completed):
    root, *_ = completed
    _failed(root)
    write_finalize_status(root, status="pending", retry_failed=True)
    write_finalize_status(root, status="failed", error={"error_code": "result_finalize_failed", "exception_type": "ValueError", "message": "原合同仍不满足"})
    events = [e for e in EventStore(root).read_events() if e.payload.get("diagnostic_type") == "result_finalize_attempt"]
    assert [e.payload["finalize"]["status"] for e in events] == ["pending", "failed", "pending", "failed"]
    assert events[1].payload["finalize"]["error"]["message"] == "组装输出暂不可写"
    assert events[3].payload["finalize"]["error"]["message"] == "原合同仍不满足"


def test_resume_reconstructs_outputs_from_verified_checkpoints(completed):
    root, dag, service, kwargs, original, calls = completed
    path = root / "operator-dag-run.json"
    record = json.loads(path.read_text(encoding="utf-8"))
    record["outputs"] = {"admission": {"admission": {"unbound": "output"}}}
    path.write_text(canonical_json(record), encoding="utf-8")
    def forbid(_): raise AssertionError("恢复不得重算")
    with _patched_runtime_adapters(dag, forbid):
        recovered = service.execute(**kwargs, resume=True)
    assert recovered["outputs"] == original["outputs"]
    assert calls == ["admission"]
