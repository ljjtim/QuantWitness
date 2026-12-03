"""节点尝试执行、资源验收和正式 checkpoint 交接。"""

from __future__ import annotations

import base64
import importlib
import json
import logging
import sys
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Generator, Mapping

from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification,
    activate_artifact_verification,
)
from research_pipeline.extensions import OperatorDefinition
from research_pipeline.platform import typed_canonical_hash

from .artifact_lifecycle import AttemptArtifactLifecycle
from .artifacts import CheckpointExpectation
from .checkpoint import CheckpointStore
from .contracts import ArtifactRef, DeterminismContext, NodeSpec, ResourceBudget
from .dag_parallel import DagUsageSampler, SpawnCall, supervisor_memory_reserve
from .diagnostics import safe_error_summary
from .errors import RuntimeIntegrityError, RuntimeWorkerError
from .events import RuntimeEvent
from .external_artifact import ExternalArtifactStore
from .graph import DagSpec
from .identity import AuditEnvironmentManifest, ExecutionIdentity
from .liveness import RuntimeLiveness
from .operator_definitions import production_runtime_adapter_code_hash
from .operator_runtime import (
    RUNTIME_NODE_VALUE_VERSION,
    OperatorRuntimeContext,
    RuntimeCompletionMetadata,
    RuntimeNodeContext,
    RuntimeNodeOutputs,
    RuntimeNodeValue,
)
from .project_node_runner import ProjectNodeRunner
from .reconciliation import CheckpointReconciler, CheckpointSource
from .resource_governor import (
    ResourceUsageSampler,
    ResourceVector,
    _require_sampled_resources,
)
from .scheduler import ExecutionMode, ReadyCandidate, ReservationLedger
from .store import EventStore

if TYPE_CHECKING:
    from .resource_pool import ResourceGovernor, ResourceLease


@dataclass(frozen=True, kw_only=True)
class RunExecutionContext:
    """同一运行内各节点尝试共用的冻结配置和存储。"""

    root: Path
    record_path: Path
    base_record: Mapping[str, object]
    run_id: str
    project_id: str
    dag: DagSpec
    environment: object
    determinism: DeterminismContext
    audit_environment: AuditEnvironmentManifest
    root_seed: int
    fixed_clock: str
    mode: ExecutionMode
    workers: int
    spawn_environment: bytes | None
    retry_node_id: str | None
    events: EventStore
    checkpoints: CheckpointStore
    external: ExternalArtifactStore
    verification_session: RunScopedArtifactVerification
    reuse_sources: tuple[CheckpointSource, ...]
    project_runner: ProjectNodeRunner
    reconciler: CheckpointReconciler
    owner: RuntimeLiveness
    process_slots: Mapping[str, int]
    local_process_slots: int | None
    memory_capacity: int | None
    effective_budgets: Mapping[str, ResourceBudget]
    reservation_budgets: Mapping[str, ResourceBudget]
    resource_ledger: ReservationLedger | None
    resource_governor: ResourceGovernor | None
    resource_timeout_seconds: float | None
    run_lease: ResourceLease | None

    @property
    def parallel(self) -> bool:
        return self.mode != ExecutionMode.DETERMINISTIC_SERIAL


class NodeAttemptExecutor:
    """按同一运行配置执行节点尝试，交给调度器实际输出。"""

    def __init__(
        self,
        context: RunExecutionContext,
        *,
        definitions: Mapping[str, OperatorDefinition],
        identity: Callable[
            [NodeSpec, tuple[ArtifactRef, ...], DeterminismContext],
            tuple[ExecutionIdentity, CheckpointExpectation],
        ],
        validate_outputs: Callable[[NodeSpec, RuntimeNodeOutputs], None],
        record_status: Callable[..., RuntimeEvent],
        write_record: Callable[[Path, Mapping[str, object]], None],
        outputs: dict[str, RuntimeNodeOutputs],
        reused: list[str],
    ) -> None:
        self.context = context
        self.definitions = definitions
        self.identity = identity
        self.validate_outputs = validate_outputs
        self.record_status = record_status
        self.write_record = write_record
        self.outputs = outputs
        self.reused = reused
        self.nodes = {node.node_id: node for node in context.dag.nodes}

    def is_exclusive(self, node_id: str) -> bool:
        node = self.nodes[node_id]
        return (
            not node.pure
            or "holdout" in node.implementation_id
            or node.implementation_id == "research.model.selection.v2"
            or node.implementation_id not in self.definitions
        )

    def execute_node(self, topological_level: int, node_id: str) -> Generator[SpawnCall, object, None]:
        run = self.context
        node = self.nodes[node_id]
        events = run.events
        checkpoints = run.checkpoints
        external = run.external
        owner = run.owner
        run_id = run.run_id
        parallel = run.parallel
        values_by_port = node_inputs(run.dag, node, self.outputs)
        semantic_inputs = tuple(
            value.artifact_ref for _, value in sorted(values_by_port.items())
        )
        identity, expectation = self.identity(node, semantic_inputs, run.determinism)
        saved_outputs = run.reconciler.load_committed_outputs(
            events=events, node=node, expectation=expectation, checkpoints=checkpoints, external=external,
        )
        if saved_outputs is not None:
            self._register_model_tables(node, saved_outputs)
            self.outputs[node_id] = saved_outputs
            self.reused.append(node_id)
            run.reconciler.reconcile_success(
                events, run_id, node_id, expectation.node_execution_id,
            )
            owner.complete_dag_nodes(len(self.outputs))
            return
        reused_from = None
        if node.cacheable and node.pure:
            reused_from = run.reconciler.reuse_cross_run_checkpoint(
                node=node,
                expectation=expectation,
                identity=identity,
                sources=run.reuse_sources,
                target_checkpoints=checkpoints,
                target_external=external,
                root_seed=run.root_seed,
                fixed_clock=run.fixed_clock,
            )
        if reused_from is not None:
            source_run_id, source_manifest, node_outputs = reused_from
            self._register_model_tables(node, node_outputs)
            self.outputs[node_id] = node_outputs
            self.reused.append(node_id)
            events.append(
                run_id,
                "diagnostic",
                {
                    "diagnostic_type": "cross_run_checkpoint_reused",
                    "node_execution_id": expectation.node_execution_id,
                    "reused_from_run_id": source_run_id,
                    "source_checkpoint_manifest_hash": source_manifest.manifest_hash,
                },
                command_id=f"{node_id}:cross-run-reused:{source_run_id}",
                node_id=node_id,
            )
            run.reconciler.reconcile_success(
                events, run_id, node_id, expectation.node_execution_id
            )
            owner.complete_dag_nodes(len(self.outputs))
            return
        current = events.node_status(node_id)
        recovered_interruption = False
        if current in {"waiting_for_resources", "running"}:
            recovered_interruption = run.reconciler.recover_interrupted_attempt(
                events,
                run_id,
                node_id,
            )
            current = events.node_status(node_id)
        if (
            current == "retryable_failed"
            and run.retry_node_id != node_id
            and not recovered_interruption
        ):
            raise RuntimeIntegrityError(f"节点 {node_id} 失败；必须显式 retry-node")
        attempts_used = sum(
            event.node_id == node_id
            and event.kind == "attempt_status_changed"
            and event.payload.get("status") == "pending"
            for event in events.events_for_node(node_id)
        )
        if (
            current == "retryable_failed"
            and attempts_used >= node.retry_policy.max_attempts
        ):
            self.record_status(
                events,
                run_id,
                "node",
                "exhausted",
                command_id=f"{node_id}:exhausted:{attempts_used}",
                node_id=node_id,
            )
            if not parallel:
                self.record_status(
                    events, run_id, "run", "failed", command_id=f"run:failed:{node_id}"
                )
                self.write_record(run.record_path, {**run.base_record, "status": "failed"})
            raise RuntimeWorkerError(f"operator 节点重试次数耗尽: {node_id}")
        if current is None:
            self.record_status(
                events,
                run_id,
                "node",
                "pending",
                command_id=f"{node_id}:pending",
                node_id=node_id,
            )
            current = "pending"
        transition_suffix = events.event_count
        if current in {"pending", "retryable_failed"}:
            self.record_status(
                events,
                run_id,
                "node",
                "ready",
                command_id=f"{node_id}:ready:{transition_suffix}",
                node_id=node_id,
            )
        elif current != "ready":
            raise RuntimeIntegrityError(
                f"节点 {node_id} 当前状态不可执行: {current}"
            )
        attempt_number = attempts_used + 1
        attempt_id = f"{node_id}-attempt-{attempt_number}"
        for status in ("pending", "admitted", "ready"):
            self.record_status(
                events,
                run_id,
                "attempt",
                status,
                command_id=f"{attempt_id}:{status}",
                node_id=node_id,
                attempt_id=attempt_id,
            )
        governor = run.resource_governor
        resource_ledger = run.resource_ledger
        process_slots = run.process_slots.get(node_id, 1)
        effective_budget = run.effective_budgets[node_id]
        reservation_budget = run.reservation_budgets[node_id]
        verification_session = run.verification_session
        reservation_vector = ResourceVector.from_budget(
            reservation_budget,
            process_slots=process_slots,
        )
        queued_at = datetime.now().astimezone().isoformat()
        queue_started = time.monotonic()
        waiting_payload = {
            "queued_at": queued_at,
            "requested_resources": reservation_vector.to_dict(),
        }
        self.record_status(
            events,
            run_id,
            "node",
            "waiting_for_resources",
            command_id=f"{node_id}:waiting:{transition_suffix}",
            node_id=node_id,
            details=waiting_payload,
        )
        self.record_status(
            events,
            run_id,
            "attempt",
            "waiting_for_resources",
            command_id=f"{attempt_id}:waiting",
            node_id=node_id,
            attempt_id=attempt_id,
            details=waiting_payload,
        )
        work_dir = run.root / "work" / attempt_id
        lease: ResourceLease | None = None
        local_reservation: ReadyCandidate | None = None
        sampler = None
        sampler_context = None
        checkpoint_committed = False
        lifecycle = AttemptArtifactLifecycle(run.root, node_id, attempt_id, external)
        liveness: RuntimeLiveness | None = None
        try:
            liveness = owner
            liveness.set_node(
                node_id=node_id, attempt_id=attempt_id,
                requested_resources=reservation_vector.to_dict(),
            )
            if resource_ledger is not None:
                local_reservation = ReadyCandidate(
                    topological_level,
                    node_id,
                    None,
                    reservation_budget,
                )
                resource_ledger.reserve(local_reservation)
            if governor is not None:
                lease = governor.acquire(
                    owner_id=f"{run.project_id}/{run_id}/{node_id}/{attempt_id}",
                    vector=reservation_vector,
                    timeout_seconds=float(run.resource_timeout_seconds),
                    parent_lease_id=run.run_lease.lease_id if run.run_lease is not None else None,
                )
            acquired_at = datetime.now().astimezone().isoformat()
            wait_milliseconds = max(
                0,
                round((time.monotonic() - queue_started) * 1000),
            )
            running_payload = {
                "acquired_at": acquired_at,
                "queued_at": queued_at,
                "requested_resources": reservation_vector.to_dict(),
                "wait_milliseconds": wait_milliseconds,
            }
            self.record_status(
                events,
                run_id,
                "node",
                "running",
                command_id=f"{node_id}:running:{transition_suffix}",
                node_id=node_id,
                details=running_payload,
            )
            liveness.update(
                "executing",
                reserved_resources=reservation_vector.to_dict(),
            )
            self.record_status(
                events,
                run_id,
                "attempt",
                "running",
                command_id=f"{attempt_id}:running",
                node_id=node_id,
                attempt_id=attempt_id,
                details=running_payload,
            )
            work_dir.mkdir(parents=True, exist_ok=False)
            wall_seconds = effective_budget.wall_seconds
            attempt_deadline = time.monotonic() + wall_seconds if wall_seconds else None

            with ExitStack() as stack:
                stack.enter_context(lifecycle.external_staging_scope())
                if lease is not None:
                    stack.enter_context(
                        governor.maintained_lease(lease)
                    )
                if governor is not None or parallel or run.local_process_slots is not None:
                    sampler_context = stack.enter_context(ExitStack())
                    sampler_type = (DagUsageSampler if parallel and node.implementation_id in self.definitions
                                    else ResourceUsageSampler)
                    scope = {"additional_scratch_roots": (checkpoints.staging_root / attempt_id,)}
                    if run.local_process_slots is not None and not parallel:
                        scope["interval_seconds"] = 1.0
                    sampler = sampler_context.enter_context(sampler_type(work_dir, **scope))

                node_context = RuntimeNodeContext(
                    node=node,
                    inputs=values_by_port,
                    work_dir=work_dir,
                    external_store=external,
                    root_seed=run.root_seed,
                    fixed_clock=run.fixed_clock,
                    effective_resource_budget=effective_budget,
                    resource_governor=governor,
                    resource_lease=lease,
                    attempt_deadline_monotonic=attempt_deadline,
                    resource_check=(None if parallel else partial(
                        self._check_sampled_resources, sampler, effective_budget, reservation_vector,
                    )),
                    process_slots=process_slots,
                    parallel_workers=(min(run.workers, node.resource_budget.cpu_slots,
                                          max(1, process_slots - 1))
                                      if parallel else 1),
                )
                definition = self.definitions.get(node.implementation_id)
                if definition is not None:
                    adapter_ref = definition.runtime_adapter_ref
                    require_adapter_code_identity(definition)
                    if parallel:
                        raw_outputs = yield SpawnCall(
                            adapter_ref.module_name, adapter_ref.symbol_name,
                            node_context, run.spawn_environment, run_id, attempt_id,
                            external, verification_session, sampler,
                        )
                    else:
                        module = importlib.import_module(adapter_ref.module_name)
                        adapter = getattr(module, adapter_ref.symbol_name, None)
                        if not callable(adapter):
                            raise RuntimeIntegrityError("正式 Runtime adapter 不可调用")
                        with activate_artifact_verification(verification_session):
                            raw_outputs = adapter(
                                OperatorRuntimeContext(node_context, run.environment)
                            )
                else:
                    with activate_artifact_verification(verification_session):
                        raw_outputs = run.project_runner.execute_project_node(
                            node_context=node_context,
                            run_id=run_id,
                            attempt_id=attempt_id,
                            node_execution_id=expectation.node_execution_id,
                            environment=run.environment,
                            progress=owner,
                            lifecycle=lifecycle,
                        )
                node_context.remaining_resource_budget()
                node_outputs = coerce_outputs(node, raw_outputs)
                self.validate_outputs(node, node_outputs)
                if (definition is not None and definition.runtime_adapter_ref.symbol_name
                        == "execute_data_columnar_materialize_v1"):
                    lifecycle.register_request_data(node_outputs)
                liveness.update("checkpointing")
                events.append(
                    run_id,
                    "execution_completed",
                    {
                        "result_hash": typed_canonical_hash({
                            port: value.artifact_ref.to_dict()
                            for port, value in node_outputs.values.items()
                        })
                    },
                    command_id=f"{attempt_id}:execution_completed",
                    node_id=node_id,
                    attempt_id=attempt_id,
                )
                checkpoints.commit_bytes(
                    expectation=expectation,
                    attempt_id=attempt_id,
                    content=node_outputs.checkpoint_bytes(),
                    outputs=node_outputs.artifact_refs,
                    audit_environment_digest=run.audit_environment.manifest_digest,
                    execution_identity_digest=identity.identity_digest,
                    root_seed=run.root_seed,
                    fixed_clock=run.fixed_clock,
                    phase_hook=partial(self._checkpoint_phase, node_id, attempt_id, expectation),
                    before_publish=partial(
                        self._require_resources_before_publish,
                        node_context, lifecycle, sampler, sampler_context, reservation_vector,
                    ),
                )
                checkpoint_committed = True
                committed = {"node_execution_id": expectation.node_execution_id}
                if sampler is not None:
                    committed["resource_usage"] = {
                        "peak_rss_bytes": sampler.peak_rss_bytes,
                        "peak_scratch_bytes": sampler.peak_scratch_bytes,
                        "max_processes": sampler.max_processes,
                        "wall_milliseconds": sampler.wall_milliseconds,
                    }
                events.append(
                    run_id,
                    "checkpoint_committed",
                    committed,
                    command_id=f"{attempt_id}:checkpoint_committed",
                    node_id=node_id,
                    attempt_id=attempt_id,
                )
        except BaseException as exc:
            diagnostic = safe_error_summary(
                exc,
                default_error_code="operator_execution_failed",
            )
            self.record_status(
                events,
                run_id,
                "attempt",
                "failed",
                command_id=f"{attempt_id}:failed",
                node_id=node_id,
                attempt_id=attempt_id,
            )
            events.append(
                run_id,
                "diagnostic",
                diagnostic,
                command_id=f"{attempt_id}:diagnostic",
                node_id=node_id,
                attempt_id=attempt_id,
            )
            retry_allowed = (
                diagnostic["error_code"] in node.retry_policy.retryable_codes
                and attempt_number < node.retry_policy.max_attempts
            )
            node_failure_status = (
                "retryable_failed" if retry_allowed else "exhausted"
            )
            run_failure_status = "paused" if retry_allowed else "failed"
            self.record_status(
                events,
                run_id,
                "node",
                node_failure_status,
                command_id=f"{attempt_id}:node-failed",
                node_id=node_id,
            )
            if not parallel:
                self.record_status(
                    events, run_id, "run", run_failure_status,
                    command_id=f"run:{run_failure_status}:{attempt_id}",
                )
                self.write_record(run.record_path, {**run.base_record, "status": run_failure_status})
            failure_payload = getattr(exc, "failure_payload", None)
            raise RuntimeWorkerError(
                f"operator 节点执行失败: {node_id}: {diagnostic['message']}",
                error_code=str(diagnostic["error_code"]),
                failure_payload=(
                    failure_payload
                    if isinstance(failure_payload, Mapping)
                    else None
                ),
            ) from exc
        finally:
            if lease is not None:
                _release_resource_lease(governor, lease, sys.exc_info()[1])
            if local_reservation is not None:
                resource_ledger.release(local_reservation.key)
        self.record_status(
            events,
            run_id,
            "attempt",
            "succeeded",
            command_id=f"{attempt_id}:succeeded",
            node_id=node_id,
            attempt_id=attempt_id,
        )
        self.record_status(
            events,
            run_id,
            "node",
            "succeeded",
            command_id=f"{node_id}:succeeded",
            node_id=node_id,
        )
        lifecycle.release(checkpoint_committed=checkpoint_committed)
        self._register_model_tables(node, node_outputs, executed=True)
        self.outputs[node_id] = node_outputs
        owner.complete_dag_nodes(len(self.outputs))

    def _checkpoint_phase(
        self, node_id: str, attempt_id: str, expectation: CheckpointExpectation, phase: str,
    ) -> None:
        if phase == "checkpoint_prepared":
            self.context.events.append(
                self.context.run_id, "checkpoint_prepared",
                {"node_execution_id": expectation.node_execution_id},
                command_id=f"{attempt_id}:checkpoint_prepared",
                node_id=node_id, attempt_id=attempt_id,
            )

    @staticmethod
    def _check_sampled_resources(sampler, budget: ResourceBudget, reservation: ResourceVector) -> None:
        # 使用已观察到的峰值，保留当前采样。
        if sampler is not None:
            _require_sampled_resources(sampler, budget=budget, reservation=reservation)

    def _require_resources_before_publish(
        self, node_context: RuntimeNodeContext, lifecycle: AttemptArtifactLifecycle,
        sampler, sampler_context: ExitStack | None, reservation: ResourceVector,
    ) -> None:
        run = self.context
        if sampler is not None:
            sampler_context.close()
            self._check_sampled_resources(sampler, node_context.effective_resource_budget, reservation)
        if run.parallel:
            reserved = sum(run.reservation_budgets[key].memory_bytes for key in run.resource_ledger.active_keys)
            if supervisor_memory_reserve() + reserved > run.memory_capacity:
                raise RuntimeWorkerError(
                    "checkpoint 发布前运行内存超过总容量", error_code="resource_exceeded",
                )
        node_context.remaining_resource_budget()
        lifecycle.resources_accepted = True

    def _register_model_tables(self, node: NodeSpec, node_outputs: RuntimeNodeOutputs, *, executed: bool = False) -> None:
        run = self.context
        external = run.external
        verification_session = run.verification_session
        supported = {
            "research.model.split-manifest.v2", "research.model.fit.v2",
            "research.model.predict.v2", "research.model.fold-metrics.v2",
            "research.model.selection.v2", "research.model.import.v1",
        }
        if node.implementation_id not in supported or node.implementation_id not in self.definitions:
            return
        if node.implementation_id == "research.model.import.v1":
            from .model_import_source import verify_completed_model_source
            parameters = run.environment.node_parameters[node.node_id]
            if not executed:
                with activate_artifact_verification(verification_session):
                    verify_completed_model_source(parameters)
            source = parameters.get("source_manifest_json")
            source = json.loads(source) if isinstance(source, str) else source
            if not isinstance(source, Mapping):
                raise RuntimeIntegrityError("模型导入生产证明缺少冻结来源")
            if source.get("source_kind") == "published_result":
                expected = {
                    "splits": ("research.model-split-manifest.v2", "split_files"),
                    "models": ("research.model-fits.v2", "fit_files"),
                }
                for port, (artifact_type, files_field) in expected.items():
                    commit = node_outputs.values[port].external_commit
                    if (
                        commit.artifact_name != port
                        or commit.artifact_type != artifact_type
                        or commit.files != source.get(files_field)
                    ):
                        raise RuntimeIntegrityError("模型导入生产证明与实际输出不一致")
            else:
                for port, field in (("splits", "split_commit"), ("models", "fit_commit")):
                    if node_outputs.values[port].external_commit.to_dict() != source[field]:
                        raise RuntimeIntegrityError("模型导入生产证明与实际输出不一致")
        from .logical_table_verification import register_produced_tables
        for port, value in node_outputs.values.items():
            if node.implementation_id == "research.model.import.v1" and port != "splits":
                continue
            commit = value.external_commit
            if commit is not None:
                if external.verify(commit.semantic_hash) != commit:
                    raise RuntimeIntegrityError("模型生产证明工件身份不一致")
                register_produced_tables(verification_session,
                                        external.objects_root / commit.semantic_hash, commit)


def node_inputs(
    dag: DagSpec,
    node: NodeSpec,
    outputs: Mapping[str, RuntimeNodeOutputs],
) -> dict[str, RuntimeNodeValue]:
    incoming = sorted(
        (edge for edge in dag.edges if edge.target_node == node.node_id),
        key=lambda edge: edge.target_port,
    )
    try:
        return {
            edge.target_port: outputs[edge.source_node].values[edge.source_port]
            for edge in incoming
        }
    except KeyError as exc:
        raise RuntimeIntegrityError("DAG 输入引用缺少 source node/port 输出") from exc


def decode_outputs(
    content: bytes, external: ExternalArtifactStore
) -> RuntimeNodeOutputs:
    try:
        payload = json.loads(content.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeIntegrityError("checkpoint node value 无法解析") from exc
    if (
        not isinstance(payload, Mapping)
        or set(payload) != {
            "completion_metadata",
            "contract_version",
            "outputs",
        }
        or payload.get("contract_version") != RUNTIME_NODE_VALUE_VERSION
        or not isinstance(payload.get("outputs"), Mapping)
        or not payload["outputs"]
    ):
        raise RuntimeIntegrityError("checkpoint node value schema 无效")
    values = {}
    for port, raw_value in payload["outputs"].items():
        if not isinstance(port, str) or not isinstance(raw_value, Mapping):
            raise RuntimeIntegrityError("checkpoint output 端口 schema 无效")
        expected = {"artifact_ref", "kind"}
        if raw_value.get("kind") == "inline":
            expected.add("content_base64")
        if set(raw_value) != expected:
            raise RuntimeIntegrityError("checkpoint output value schema 无效")
        artifact = ArtifactRef.from_dict(dict(raw_value["artifact_ref"]))
        if artifact.name != port:
            raise RuntimeIntegrityError("checkpoint output 端口与引用名称不一致")
        if raw_value["kind"] == "inline":
            try:
                raw = base64.b64decode(raw_value["content_base64"], validate=True)
            except (ValueError, TypeError) as exc:
                raise RuntimeIntegrityError(
                    "checkpoint inline value base64 无效"
                ) from exc
            values[port] = RuntimeNodeValue(artifact, inline_content=raw)
            continue
        if raw_value["kind"] != "external":
            raise RuntimeIntegrityError("checkpoint node value kind 无效")
        commit = external.verify(artifact.artifact_key)
        values[port] = RuntimeNodeValue.external(commit)
    raw_metadata = payload["completion_metadata"]
    if raw_metadata is not None and not isinstance(raw_metadata, Mapping):
        raise RuntimeIntegrityError("checkpoint completion metadata schema 无效")
    metadata = (
        None
        if raw_metadata is None
        else RuntimeCompletionMetadata.from_dict(raw_metadata)
    )
    return RuntimeNodeOutputs(values, completion_metadata=metadata)


def coerce_outputs(node: NodeSpec, value: object) -> RuntimeNodeOutputs:
    if isinstance(value, RuntimeNodeOutputs):
        return value
    if isinstance(value, RuntimeNodeValue) and len(node.output_types) == 1:
        return RuntimeNodeOutputs.single(value)
    raise RuntimeIntegrityError(f"节点 {node.node_id} 未返回按端口索引的 typed outputs")


def require_adapter_code_identity(definition) -> None:
    reference = definition.runtime_adapter_ref
    if production_runtime_adapter_code_hash(reference.adapter_id) != reference.code_hash:
        raise RuntimeIntegrityError(
            f"正式 Runtime adapter 源码摘要漂移: {reference.adapter_id}"
        )


def _release_resource_lease(governor, lease, active_error: BaseException | None) -> None:
    try:
        governor.release(lease)
    except Exception as release_error:
        if active_error is None:
            raise
        secondary = safe_error_summary(
            release_error, default_error_code="resource_release_failed",
        )
        logging.getLogger(__name__).error(
            "执行失败后的资源租约未释放: %s: %s",
            secondary["exception_type"], secondary["message"],
        )


@contextmanager
def _resource_lease_cleanup(governor, lease):
    active_error = None
    try:
        yield
    except BaseException as exc:
        active_error = exc
        raise
    finally:
        _release_resource_lease(governor, lease, active_error)

