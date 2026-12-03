from __future__ import annotations

from argparse import Namespace
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from research_pipeline.application import research_run, runtime_lifecycle
from research_pipeline.data_plane import DataPlaneRequestExecutionError
from research_pipeline.data_plane.research_data_bundle import build_research_data_bundle
from research_pipeline.platform import canonical_json
from research_pipeline.platform.redaction import redact_text as platform_redact_text
from research_pipeline.runtime import (
    AuditEnvironmentManifest,
    CheckpointPolicy,
    DagSpec,
    EventStore,
    ExecutionMode,
    ExternalArtifactStore,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeExecutionService,
    RuntimeIntegrityError,
    RuntimeNodeOutputs,
    RuntimeNodeValue,
    RuntimeWorkerError,
)
from research_pipeline.runtime.liveness import RuntimeLiveness, read_runtime_liveness
from research_pipeline.runtime.diagnostics import (
    read_finalize_status,
    redact_text as runtime_redact_text,
    safe_error_summary,
    write_finalize_status,
)
from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
)
from research_pipeline.runtime import liveness as liveness_module
from test_generic_lifecycle import _patched_runtime_adapters


def _node(*, max_attempts: int = 2) -> NodeSpec:
    definition = build_mainline_operator_manifest().require_operator(
        "data.catalog.admission", "1.0.0"
    )
    return NodeSpec(
        "admission",
        definition.implementation_ref.implementation_id,
        (),
        tuple(
            (item.port, item.artifact_type) for item in definition.output_schema
        ),
        ResourceBudget(1024 * 1024, 1, 1024 * 1024, 30),
        RetryPolicy(max_attempts, ("operator_execution_failed", "worker_crash")),
        CheckpointPolicy.REQUIRED,
        PartitionSpec(False),
        configuration_hash="f" * 64,
    )


def _dag(*, max_attempts: int = 2, configuration_hash: str = "f" * 64) -> DagSpec:
    source = _node(max_attempts=max_attempts)
    source = NodeSpec(
        source.node_id,
        source.implementation_id,
        source.input_types,
        source.output_types,
        source.resource_budget,
        source.retry_policy,
        source.checkpoint_policy,
        source.partition,
        source.cacheable,
        source.pure,
        source.contract_version,
        configuration_hash,
    )
    return DagSpec("recovery_diagnostic_fixture", (source,), ())


def _service(
    *,
    result_table_requirements_by_node=None,
) -> RuntimeExecutionService:
    audit = AuditEnvironmentManifest.capture(
        build_artifact_digest="a" * 64,
        dependency_distribution_digests={"numpy": "b" * 64},
    )
    return RuntimeExecutionService(
        audit_environment=audit,
        numerical_backend_names=("numpy",),
        result_table_requirements_by_node=result_table_requirements_by_node,
    )


def _append_run_prefix(store: EventStore, *, run_id: str = "run-1") -> None:
    for status in ("created", "planned", "running"):
        store.append(
            run_id,
            "run_status_changed",
            {"status": status},
            command_id=f"run:{status}",
        )


def _write_record(root: Path, dag: DagSpec, *, status: str) -> None:
    (root / "operator-dag-run.json").write_text(
        canonical_json(
            {
                "run_id": "run-1",
                "status": status,
                "dag": dag.to_dict(),
            }
        ),
        encoding="utf-8",
    )
    (root / "operator-dag-invocation.json").write_text(
        canonical_json({"result_store": str(root / "results")}),
        encoding="utf-8",
    )


def _inspect(root: Path, monkeypatch, dag: DagSpec, checkpoints) -> dict[str, object]:
    monkeypatch.setattr(
        research_run,
        "inspect_operator_graph",
        lambda _root: {"dag": dag, "checkpoints": checkpoints},
    )
    return runtime_lifecycle._execute(
        Namespace(command="inspect", run_root=str(root), node=None)
    )


def test_inspect_not_started_rejects_drifted_invocation(tmp_path, monkeypatch) -> None:
    root = tmp_path / "run"
    root.mkdir()
    (root / "operator-dag-invocation.json").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        research_run,
        "_load_operator_invocation",
        lambda _root: (_ for _ in ()).throw(ValueError("invocation hash 漂移")),
    )

    inspected = runtime_lifecycle._execute(
        Namespace(command="inspect", run_root=str(root), node=None)
    )

    assert inspected["run_status"] == "not_started"
    assert inspected["contract_version"] == "research-operator-dag-inspection-v3"
    assert inspected["identity_issue"]["message"] == "invocation hash 漂移"
    assert inspected["recommended_action"] == "readmit-new-run"
    assert inspected["required_inputs"] == [
        "package_changes",
        "admission_inputs",
    ]
    assert inspected["next_command_argv"][-1] == "--help"
    assert inspected["next_command"] == runtime_lifecycle.render_powershell_command(
        inspected["next_command_argv"]
    )


def test_runtime_liveness_projection_reports_phase_and_stale_health(
    tmp_path: Path,
) -> None:
    liveness = RuntimeLiveness(
        tmp_path,
        run_id="run-1",
        node_id="node-1",
        attempt_id="attempt-1",
        phase="waiting_for_resources",
        requested_resources={"memory_bytes": 1},
        interval_seconds=0.01,
    ).start()
    try:
        waiting = read_runtime_liveness(tmp_path)
        assert waiting is not None
        assert waiting["phase"] == "waiting_for_resources"
        liveness.update(
            "executing",
            reserved_resources={"memory_bytes": 1},
        )
        executing = read_runtime_liveness(tmp_path)
        assert executing is not None
        assert executing["phase"] == "executing"
        assert executing["progress"] is None
    finally:
        liveness.stop()


def test_resource_wait_liveness_does_not_turn_into_execution_after_ten_seconds(
    tmp_path: Path,
    monkeypatch,
) -> None:
    moments = iter((
        "2026-09-28T00:00:00+00:00",
        "2026-09-28T00:00:00+00:00",
        "2026-09-28T00:00:11+00:00",
    ))
    monkeypatch.setattr(liveness_module, "_utc_now", lambda: next(moments, "2026-09-28T00:00:11+00:00"))
    liveness = RuntimeLiveness(
        tmp_path,
        run_id="run-1",
        node_id="node-1",
        attempt_id="attempt-1",
        phase="waiting_for_resources",
        requested_resources={"memory_bytes": 1},
        interval_seconds=60,
    ).start()
    try:
        liveness.update("waiting_for_resources")
        projection = read_runtime_liveness(tmp_path)
        assert projection is not None
        assert projection["phase"] == "waiting_for_resources"
        assert projection["phase_started_at"] == "2026-09-28T00:00:00+00:00"
        assert projection["heartbeat_at"] == "2026-09-28T00:00:11+00:00"
        assert projection["reserved_resources"] == {}
        assert projection["progress"] is None
    finally:
        liveness.stop()


def test_report_action_uses_result_without_reopening_plan(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "run"
    root.mkdir()
    result_store = tmp_path / "results"
    result_directory = result_store / "project" / ("a" * 64) / ("b" * 64)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("报告建议只能引用正式 Result")

    import research_pipeline.results as results_module
    monkeypatch.setattr(results_module, "ResultStore", forbidden)
    action, reason, command = runtime_lifecycle._report_action(
        root=root,
        finalize={"result_directory": str(result_directory)},
        result_store=None,
        reason="正式结果待报告",
    )
    assert (action, reason) == ("report", "正式结果待报告")
    assert "--verifier-bundle" not in command
    assert "--help" not in command
    assert "--result-store" in command and "--output" in command
    assert str(result_directory) in command
    assert command.endswith("--json")


def test_inspect_projects_resource_wait_and_checkpoint_without_new_state(
    tmp_path: Path,
    monkeypatch,
) -> None:
    dag = _dag()
    root = tmp_path / "run"
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "ready", "waiting_for_resources"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    for status in ("pending", "admitted", "ready", "waiting_for_resources"):
        store.append(
            "run-1",
            "attempt_status_changed",
            {"status": status},
            command_id=f"attempt:{status}",
            node_id="admission",
            attempt_id="admission-attempt-1",
        )
    _write_record(root, dag, status="created")
    liveness = RuntimeLiveness(
        root,
        run_id="run-1",
        node_id="admission",
        attempt_id="admission-attempt-1",
        phase="waiting_for_resources",
        requested_resources={"memory_bytes": 1},
        interval_seconds=0.01,
    ).start()
    try:
        waiting = _inspect(
            root,
            monkeypatch,
            dag,
            {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
        )
        assert waiting["runtime_phase"] == "waiting_for_resources"
        assert waiting["nodes"]["admission"]["phase"] == "waiting_for_resources"
        assert waiting["nodes"]["admission"]["liveness"]["health"] == "healthy"
        assert waiting["nodes"]["admission"]["liveness"]["progress"] is None

        for status in ("running",):
            store.append(
                "run-1",
                "node_status_changed",
                {"status": status},
                command_id=f"node:{status}",
                node_id="admission",
            )
            store.append(
                "run-1",
                "attempt_status_changed",
                {"status": status},
                command_id=f"attempt:{status}",
                node_id="admission",
                attempt_id="admission-attempt-1",
            )
        store.append(
            "run-1",
            "execution_completed",
            {"result_hash": "a" * 64},
            command_id="attempt:execution-completed",
            node_id="admission",
            attempt_id="admission-attempt-1",
        )
        liveness.update("checkpointing", reserved_resources={"memory_bytes": 1})
        checkpointing = _inspect(
            root,
            monkeypatch,
            dag,
            {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
        )
        assert checkpointing["runtime_phase"] == "checkpointing"
        assert checkpointing["nodes"]["admission"]["phase"] == "checkpointing"
    finally:
        liveness.stop()


def test_error_summary_reuses_observability_redaction_and_is_bounded() -> None:
    pem_begin = "-----BEGIN " + "PRIVATE KEY-----"
    pem_end = "-----END " + "PRIVATE KEY-----"
    error = ValueError(
        "token=secret-value postgres://user:password@localhost/db "
        f"{pem_begin}hidden{pem_end}"
    )
    summary = safe_error_summary(
        error,
        default_error_code="operator_execution_failed",
        limit=80,
    )

    assert summary["error_code"] == "operator_execution_failed"
    assert summary["exception_type"] == "ValueError"
    assert "secret-value" not in summary["message"]
    assert "user:password" not in summary["message"]
    assert "hidden" not in summary["message"]
    assert len(summary["message"]) <= 80
    assert runtime_redact_text is platform_redact_text


def test_runtime_rejects_wrong_result_prefix_when_producer_commits(
    tmp_path: Path,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    node = _node()
    port, artifact_type = node.output_types[0]
    external = ExternalArtifactStore(tmp_path / "external")
    staging = external.prepare()
    (staging / "actual").mkdir()
    pq.write_table(
        pa.table({"value": [1]}),
        staging / "actual" / "part-00000.parquet",
    )
    commit = external.commit(
        staging,
        artifact_name=port,
        artifact_type=artifact_type,
    )
    service = _service(
        result_table_requirements_by_node={
            node.node_id: (
                {
                    "table_id": "primary_statistics",
                    "source_port": port,
                    "artifact_type": artifact_type,
                    "path_prefix": "expected",
                },
            )
        }
    )
    with pytest.raises(RuntimeIntegrityError, match="可用 Parquet"):
        service._validate_outputs(
            node,
            RuntimeNodeOutputs.single(RuntimeNodeValue.external(commit)),
        )


def test_runtime_worker_diagnostic_uses_stable_code_not_message(tmp_path) -> None:
    service = _service()
    dag = _dag()
    root = tmp_path / "run"

    def fail(_context):
        raise RuntimeWorkerError(
            "这段说明可以改写，不参与程序分支",
            error_code="worker_crash",
        )

    with _patched_runtime_adapters(dag, fail):
        with pytest.raises(RuntimeWorkerError):
            service.execute(
                dag=dag,
                environment=None,
                run_root=root,
                project_id="fixture",
                root_seed=7,
                fixed_clock="2026-08-30T00:00:00+08:00",
                mode=ExecutionMode.DETERMINISTIC_SERIAL,
            )

    diagnostic = next(
        event for event in EventStore(root).read_events() if event.kind == "diagnostic"
    )
    assert diagnostic.payload["error_code"] == "worker_crash"
    assert EventStore(root).replay().run_status == "paused"


def test_runtime_failure_persists_safe_error_and_exhausts_final_attempt(
    tmp_path,
) -> None:
    service = _service()
    dag = _dag(max_attempts=1)
    root = tmp_path / "run"

    def fail(_context):
        raise ValueError("token=do-not-persist 原始合同缺少输出")

    with _patched_runtime_adapters(dag, fail):
        with pytest.raises(RuntimeWorkerError):
            service.execute(
                dag=dag,
                environment=None,
                run_root=root,
                project_id="fixture",
                root_seed=7,
                fixed_clock="2026-08-30T00:00:00+08:00",
                mode=ExecutionMode.DETERMINISTIC_SERIAL,
            )

    projection = EventStore(root).replay()
    diagnostic = next(
        event for event in EventStore(root).read_events() if event.kind == "diagnostic"
    )
    assert projection.run_status == "failed"
    assert projection.node_statuses == {"admission": "exhausted"}
    assert diagnostic.payload["error_code"] == "operator_execution_failed"
    assert diagnostic.payload["exception_type"] == "ValueError"
    assert "do-not-persist" not in diagnostic.payload["message"]
    assert "原始合同缺少输出" in diagnostic.payload["message"]


def test_data_plane_failure_context_flows_through_event_and_inspect(
    tmp_path,
    monkeypatch,
) -> None:
    service = _service()
    dag = _dag(max_attempts=1)
    root = tmp_path / "run"
    failure_context = {
        "contract_version": "data-plane-request-failure-v1",
        "request_status": "opened",
        "request_id": "margin_eligible",
        "dataset_id": "cn_equity.margin_target",
        "binding_id": "cn_equity.margin_target.local.v1",
        "object_name": "margin_target",
        "provider": "duckdb",
        "output_budget": {
            "max_rows": 1_000_000,
            "max_bytes": 64 * 1024 * 1024,
            "batch_size": 65_536,
        },
        "execution_budget": {
            "memory_bytes": 8 * 1024**3,
            "temp_bytes": 32 * 1024**3,
            "cpu_slots": 2,
        },
        "completed_request_ids": ["daily_prices"],
        "underlying_exception_type": "OutOfMemoryException",
    }

    def fail(_context):
        raise DataPlaneRequestExecutionError(
            "data-plane request 执行失败: request=margin_eligible, "
            "object=margin_target",
            failure_payload=failure_context,
        )

    with _patched_runtime_adapters(dag, fail):
        with pytest.raises(RuntimeWorkerError):
            service.execute(
                dag=dag,
                environment=None,
                run_root=root,
                project_id="fixture",
                root_seed=7,
                fixed_clock="2026-08-30T00:00:00+08:00",
                mode=ExecutionMode.DETERMINISTIC_SERIAL,
            )

    diagnostic = next(
        event for event in EventStore(root).read_events() if event.kind == "diagnostic"
    )
    assert diagnostic.payload["failure_context"] == failure_context
    assert "sql" not in json.dumps(diagnostic.payload).lower()
    (root / "operator-dag-invocation.json").write_text("{}", encoding="utf-8")

    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
    )
    assert (
        inspected["nodes"]["admission"]["last_error"]["failure_context"]
        == failure_context
    )
    assert inspected["identity_issue"] is None
    assert inspected["recommended_action"] == "readmit-new-run"
    assert "调整节点 execution memory/temp" in inspected["recommendation_reason"]
    assert "max_bytes 仅是最终输出上限" in inspected["recommendation_reason"]


def test_resource_failure_context_flows_through_runtime_and_inspect(tmp_path, monkeypatch) -> None:
    from research_pipeline.runtime.resource_governor import _require_sampled_resources
    from research_pipeline.runtime.resource_governor import ResourceVector

    service = _service()
    dag = _dag(max_attempts=1)
    root = tmp_path / "run"
    failure_context = {"code": "resource_exceeded", "exceeded": {
        "memory_bytes": {"actual": 5664579584, "limit": 2147483648},
    }}
    def fail(_context):
        _require_sampled_resources(
            SimpleNamespace(
                measurement_status="available", peak_rss_bytes=5664579584,
                peak_scratch_bytes=1817, max_processes=1, wall_milliseconds=10688,
            ),
            budget=ResourceBudget(2147483648, 1, 8589934592, 7200),
            reservation=ResourceVector(2147483648, 1, 8589934592, 1),
        )
    with _patched_runtime_adapters(dag, fail):
        with pytest.raises(RuntimeWorkerError) as caught:
            service.execute(
                dag=dag, environment=None, run_root=root, project_id="fixture",
                root_seed=7, fixed_clock="2026-08-30T00:00:00+08:00",
                mode=ExecutionMode.DETERMINISTIC_SERIAL,
            )
    assert caught.value.failure_payload == failure_context
    diagnostic = next(event for event in EventStore(root).read_events() if event.kind == "diagnostic")
    assert diagnostic.payload["failure_context"] == failure_context
    (root / "operator-dag-invocation.json").write_text("{}", encoding="utf-8")
    inspected = _inspect(
        root, monkeypatch, dag,
        {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
    )
    assert inspected["nodes"]["admission"]["last_error"]["failure_context"] == failure_context
    assert inspected["recommended_action"] == "readmit-new-run"
    assert "data-plane request" not in inspected["recommendation_reason"]
    assert "None" not in inspected["recommendation_reason"]
    assert inspected["run_status"] == "failed"
    assert inspected["nodes"]["admission"]["status"] == "exhausted"


def test_checkpoint_inspection_reuses_exact_recovery_identity(tmp_path) -> None:
    service = _service()
    dag = _dag()
    root = tmp_path / "run"

    def succeed(context):
        return RuntimeNodeValue.inline(
            name="admission",
            artifact_type=context.node.output_types[0][1],
            content=b"admitted",
        )

    with _patched_runtime_adapters(dag, succeed):
        service.execute(
            dag=dag,
            environment=None,
            run_root=root,
            project_id="fixture",
            root_seed=7,
            fixed_clock="2026-08-30T00:00:00+08:00",
            mode=ExecutionMode.DETERMINISTIC_SERIAL,
        )

    before = {
        path.relative_to(root).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in root.rglob("*")
        if path.is_file()
    }
    reusable = service.inspect_checkpoints(
        dag=dag,
        run_root=root,
        root_seed=7,
        fixed_clock="2026-08-30T00:00:00+08:00",
    )
    drifted = service.inspect_checkpoints(
        dag=_dag(configuration_hash="e" * 64),
        run_root=root,
        root_seed=7,
        fixed_clock="2026-08-30T00:00:00+08:00",
    )

    assert reusable["admission"]["status"] == "reusable"
    assert drifted["admission"]["status"] == "rejected"
    assert "当前预期不一致" in drifted["admission"]["reason"]
    after = {
        path.relative_to(root).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in root.rglob("*")
        if path.is_file()
    }
    assert after == before


def test_inspect_retry_requires_error_allowlist_and_remaining_attempt(
    tmp_path, monkeypatch
) -> None:
    dag = _dag()
    root = tmp_path / "run"
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "admitted", "ready", "running", "failed"):
        store.append(
            "run-1",
            "attempt_status_changed",
            {"status": status},
            command_id=f"attempt:{status}",
            node_id="admission",
            attempt_id="admission-attempt-1",
        )
    for status in ("pending", "ready", "running"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    store.append(
        "run-1",
        "diagnostic",
        {
            "error_code": "worker_crash",
            "exception_type": "RuntimeWorkerError",
            "message": "worker 退出",
        },
        command_id="diagnostic",
        node_id="admission",
        attempt_id="admission-attempt-1",
    )
    store.append(
        "run-1",
        "node_status_changed",
        {"status": "retryable_failed"},
        command_id="node:failed",
        node_id="admission",
    )
    store.append(
        "run-1",
        "run_status_changed",
        {"status": "paused"},
        command_id="run:paused",
    )
    _write_record(root, dag, status="paused")

    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
    )

    assert inspected["recommended_action"] == "retry-node"
    assert inspected["nodes"]["admission"]["attempts_used"] == 1
    assert inspected["nodes"]["admission"]["attempts_remaining"] == 1
    assert "--node admission" in inspected["next_command"]


@pytest.mark.parametrize(
    ("error_code", "retryable_codes", "expected_action"),
    [
        ("worker_crash", ("worker_crash",), "rerun-from"),
        ("operator_execution_failed", ("worker_crash",), "readmit-new-run"),
    ],
)
def test_inspect_terminal_failure_distinguishes_exhausted_transient_and_contract(
    tmp_path,
    monkeypatch,
    error_code,
    retryable_codes,
    expected_action,
) -> None:
    original = _node(max_attempts=1)
    node = NodeSpec(
        original.node_id,
        original.implementation_id,
        original.input_types,
        original.output_types,
        original.resource_budget,
        RetryPolicy(1, retryable_codes),
        original.checkpoint_policy,
        original.partition,
        original.cacheable,
        original.pure,
        original.contract_version,
        original.configuration_hash,
    )
    dag = DagSpec("terminal_failure_fixture", (node,), ())
    root = tmp_path / error_code
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "admitted", "ready", "running", "failed"):
        store.append(
            "run-1",
            "attempt_status_changed",
            {"status": status},
            command_id=f"attempt:{status}",
            node_id="admission",
            attempt_id="admission-attempt-1",
        )
    for status in ("pending", "ready", "running"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    store.append(
        "run-1",
        "diagnostic",
        {
            "error_code": error_code,
            "exception_type": "RuntimeWorkerError",
            "message": "失败摘要",
        },
        command_id="diagnostic",
        node_id="admission",
        attempt_id="admission-attempt-1",
    )
    store.append(
        "run-1",
        "node_status_changed",
        {"status": "exhausted"},
        command_id="node:exhausted",
        node_id="admission",
    )
    store.append(
        "run-1",
        "run_status_changed",
        {"status": "failed"},
        command_id="run:failed",
    )
    _write_record(root, dag, status="failed")

    before = {
        path.relative_to(root).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in root.rglob("*")
        if path.is_file()
    }
    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
    )
    after = {
        path.relative_to(root).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in root.rglob("*")
        if path.is_file()
    }

    assert inspected["recommended_action"] == expected_action
    assert after == before


@pytest.mark.parametrize("projection_state", ["missing", "stale"])
def test_inspect_interrupted_runtime_recommends_resume(tmp_path, monkeypatch, projection_state) -> None:
    dag = _dag()
    root = tmp_path / "run"
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "ready", "running"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    for status in ("pending", "admitted", "ready", "running"):
        store.append(
            "run-1",
            "attempt_status_changed",
            {"status": status},
            command_id=f"attempt:{status}",
            node_id="admission",
            attempt_id="admission-attempt-1",
        )
    _write_record(root, dag, status="created")
    if projection_state == "stale":
        (root / "projection.json").write_text('{"last_seq":0}', encoding="utf-8")

    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {"admission": {"status": "missing", "reusable": False, "reason": "无"}},
    )

    assert inspected["run_status"] == "running"
    assert inspected["nodes"]["admission"]["status"] == "running"
    assert (
        inspected["nodes"]["admission"]["last_error"]["error_code"]
        == "runtime_attempt_interrupted"
    )
    assert inspected["recommended_action"] == "resume"


@pytest.mark.parametrize("finalize_status", ["unknown", "pending"])
def test_inspect_runtime_success_without_finalize_terminal_recommends_resume(
    tmp_path, monkeypatch, finalize_status
) -> None:
    dag = _dag()
    root = tmp_path / "run"
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "ready", "running", "succeeded"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    store.append(
        "run-1",
        "run_status_changed",
        {"status": "succeeded"},
        command_id="run:succeeded",
    )
    _write_record(root, dag, status="succeeded")
    if finalize_status == "pending":
        write_finalize_status(root, status="pending")

    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {
            "admission": {
                "status": "reusable",
                "reusable": True,
                "reason": "通过",
            }
        },
    )

    assert inspected["finalize"]["status"] == finalize_status
    assert inspected["recommended_action"] == "resume"
    assert inspected["runtime_phase"] == "finalizing"


@pytest.mark.parametrize(
    ("result_published", "expected_action"),
    [(False, "resume"), (True, "report")],
)
def test_inspect_finalize_failure_consumes_real_result_publish_state(
    tmp_path, monkeypatch, result_published, expected_action
) -> None:
    dag = _dag()
    root = tmp_path / "run"
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "ready", "running", "succeeded"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    store.append(
        "run-1",
        "run_status_changed",
        {"status": "succeeded"},
        command_id="run:succeeded",
    )
    _write_record(root, dag, status="succeeded")
    write_finalize_status(root, status="pending")
    write_finalize_status(
        root,
        status="failed",
        result_id="result-1" if result_published else None,
        result_directory=(
            str(root / "results" / "result-1") if result_published else None
        ),
        result_published=result_published,
        error={
            "error_code": "result_finalize_failed",
            "exception_type": "ValueError",
            "message": "ResultSpec 缺少已提交输出",
        },
    )

    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {
            "admission": {
                "status": "reusable",
                "reusable": True,
                "reason": "通过",
            }
        },
    )

    assert inspected["run_status"] == "succeeded"
    assert inspected["finalize"]["status"] == "failed"
    assert inspected["finalize"]["result_published"] is result_published
    assert inspected["recommended_action"] == expected_action
    if result_published:
        assert " report " in f" {inspected['next_command']} "
    else:
        assert " resume " in f" {inspected['next_command']} "


def test_inspect_complete_runtime_and_finalize_recommends_exact_report(
    tmp_path, monkeypatch
) -> None:
    dag = _dag()
    root = tmp_path / "run"
    result_store = root / "results"
    result_directory = result_store / "result-1"
    store = EventStore(root)
    _append_run_prefix(store)
    for status in ("pending", "ready", "running", "succeeded"):
        store.append(
            "run-1",
            "node_status_changed",
            {"status": status},
            command_id=f"node:{status}",
            node_id="admission",
        )
    store.append(
        "run-1",
        "run_status_changed",
        {"status": "succeeded"},
        command_id="run:succeeded",
    )
    _write_record(root, dag, status="succeeded")
    write_finalize_status(root, status="pending")
    write_finalize_status(
        root,
        status="succeeded",
        result_id="result-1",
        result_directory=str(result_directory),
        result_published=True,
    )

    inspected = _inspect(
        root,
        monkeypatch,
        dag,
        {
            "admission": {
                "status": "reusable",
                "reusable": True,
                "reason": "通过",
            }
        },
    )

    assert inspected["recommended_action"] == "report"
    assert str(result_directory) in inspected["next_command"]
    assert str(result_store) in inspected["next_command"]
    assert "--output" in inspected["next_command"]


def test_finalize_projection_round_trip_and_old_run_unknown(tmp_path) -> None:
    root = tmp_path / "run"
    root.mkdir()
    assert read_finalize_status(root)["status"] == "unknown"

    with pytest.raises(RuntimeIntegrityError, match="先进入 pending"):
        write_finalize_status(
            root,
            status="succeeded",
            result_id="result-1",
            result_directory=str(tmp_path / "results" / "result-1"),
            result_published=True,
        )

    result = tmp_path / "results" / "result-1"
    write_finalize_status(root, status="pending")
    write_finalize_status(
        root,
        status="succeeded",
        result_id="result-1",
        result_directory=str(result),
        result_published=True,
    )

    payload = read_finalize_status(root)
    assert payload["status"] == "succeeded"
    assert payload["result_directory"] == str(result)
    assert payload["result_published"] is True
    assert json.loads((root / "result-finalize.json").read_text(encoding="utf-8")) == payload

    failed_root = tmp_path / "failed-run"
    failed_root.mkdir()
    write_finalize_status(failed_root, status="pending")
    write_finalize_status(
        failed_root,
        status="failed",
        result_id="result-1",
        result_directory=str(result),
        result_published=True,
        error={
            "error_code": "result_finalize_status_write_failed",
            "exception_type": "OSError",
            "message": "Result 已发布，但完成状态写入失败",
        },
    )
    failed_after_publish = read_finalize_status(failed_root)
    assert failed_after_publish["status"] == "failed"
    assert failed_after_publish["result_published"] is True
    assert failed_after_publish["result_id"] == "result-1"


def test_finalize_status_write_failure_keeps_published_result_truth(
    tmp_path, monkeypatch
) -> None:
    root = tmp_path / "run"
    root.mkdir()
    database = tmp_path / "isolated-input.bin"
    database.write_bytes(b"fixture")
    handoff = tmp_path / "handoff.json"
    handoff.write_text('{"references":{}}', encoding="utf-8")
    result_directory = tmp_path / "results" / "result-1"
    fake_bundle = SimpleNamespace(
        result_id="result-1",
        verification=SimpleNamespace(policy_id="policy"),
    )

    class FakeAssembler:
        def __init__(self, _root) -> None:
            pass

        def finalize(self, **_kwargs):
            _kwargs["published_hook"](fake_bundle, result_directory)
            return fake_bundle, result_directory, None

    monkeypatch.setattr(research_run, "ResultAssembler", FakeAssembler)
    monkeypatch.setattr(
        research_run.ResultSpec,
        "from_dict",
        lambda _payload: object(),
    )
    calls = []
    real_write = write_finalize_status

    def fail_succeeded_write(run_root, **kwargs):
        calls.append(kwargs["status"])
        if kwargs["status"] == "succeeded":
            raise OSError("状态目录暂时不可写")
        real_write(run_root, **kwargs)

    monkeypatch.setattr(research_run, "write_finalize_status", fail_succeeded_write)
    args = SimpleNamespace(
        run_root=str(root),
        handoff_out=str(handoff),
        result_store=str(tmp_path / "results"),
    )
    manifest = {
        "package_id": "package-1",
        "package_hash": "a" * 64,
        "package_plan_hash": "b" * 64,
        "dag_hash": "c" * 64,
        "claim_contract": {"max_claim_level": "research_observation"},
        "effective_claim_level": "research_observation",
        "consumed_request_ids": [],
        "input_claim_ceilings": {},
        "result_spec": {},
        "metric_proofs": [],
    }
    probe = (database.stat().st_size, database.stat().st_mtime_ns)

    with pytest.raises(OSError, match="状态目录暂时不可写"):
        research_run._finalize_operator_graph_result(
            args=args,
            manifest=manifest,
            admitted={},
            runtime_result=_runtime_result_with_empty_data_bundle(root),
            implementation_manifest_hash="d" * 64,
            database=database,
            database_probe=probe,
            source_databases={},
            source_database_probes={},
        )

    projection = read_finalize_status(root)
    assert calls == ["pending", "succeeded", "failed"]
    assert projection["status"] == "failed"
    assert projection["result_published"] is True
    assert projection["result_id"] == "result-1"


def test_finalize_failure_after_atomic_publish_keeps_published_result_truth(
    tmp_path, monkeypatch
) -> None:
    root = tmp_path / "run"
    root.mkdir()
    database = tmp_path / "isolated-input.bin"
    database.write_bytes(b"fixture")
    handoff = tmp_path / "handoff.json"
    handoff.write_text('{"references":{}}', encoding="utf-8")
    result_directory = tmp_path / "results" / "result-1"
    fake_bundle = SimpleNamespace(result_id="result-1")

    class FakeAssembler:
        def __init__(self, _root) -> None:
            pass

        def finalize(self, **kwargs):
            kwargs["published_hook"](fake_bundle, result_directory)
            raise OSError("Result 引用写入失败")

    monkeypatch.setattr(research_run, "ResultAssembler", FakeAssembler)
    monkeypatch.setattr(research_run.ResultSpec, "from_dict", lambda _payload: object())
    args = SimpleNamespace(
        run_root=str(root),
        handoff_out=str(handoff),
        result_store=str(tmp_path / "results"),
    )
    manifest = {
        "package_id": "package-1",
        "package_hash": "a" * 64,
        "package_plan_hash": "b" * 64,
        "dag_hash": "c" * 64,
        "claim_contract": {"max_claim_level": "research_observation"},
        "effective_claim_level": "research_observation",
        "consumed_request_ids": [],
        "input_claim_ceilings": {},
        "result_spec": {},
        "metric_proofs": [],
    }
    probe = (database.stat().st_size, database.stat().st_mtime_ns)

    with pytest.raises(OSError, match="引用写入失败"):
        research_run._finalize_operator_graph_result(
            args=args,
            manifest=manifest,
            admitted={},
            runtime_result=_runtime_result_with_empty_data_bundle(root),
            implementation_manifest_hash="d" * 64,
            database=database,
            database_probe=probe,
            source_databases={},
            source_database_probes={},
        )

    projection = read_finalize_status(root)
    assert projection["status"] == "failed"
    assert projection["result_published"] is True
    assert projection["result_id"] == "result-1"
    assert projection["result_directory"] == str(result_directory)


def _runtime_result_with_empty_data_bundle(run_root: Path) -> dict[str, object]:
    """为 finalizer 故障测试提交最小但真实的 Runtime 数据工件。"""

    store = ExternalArtifactStore(run_root / "external-artifacts")
    staging = store.prepare()
    bundle = build_research_data_bundle(admitted_plan_hashes={}, references={})
    (staging / "result.json").write_text(
        canonical_json({"data_bundle": bundle}),
        encoding="utf-8",
    )
    commit = store.commit(
        staging,
        artifact_name="data",
        artifact_type="data.columnar-bundle.v1",
    )
    return {
        "run_id": "run-1",
        "completion_metadata": {"proof_hashes": {}},
        "outputs": {"data": {"data": commit.artifact_ref.to_dict()}},
    }
