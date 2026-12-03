"""正式 OperatorDefinition DAG 的统一、可恢复本地 Runtime。"""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Mapping

from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification,
)
from research_pipeline.extensions import AdmittedProjectOperatorRegistry
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.platform.audit_mode import strict_cache_identity
from research_pipeline.platform.semantic_identity import FRAMEWORK_SEMANTIC_VERSION

from .artifacts import CheckpointExpectation
from .checkpoint import CheckpointStore
from .contracts import ArtifactRef, DeterminismContext, NodeSpec, ResourceBudget
from .dag_parallel import (
    drive_dag,
    require_spawn_environment,
    spawn_base_process_slots,
    supervisor_memory_reserve,
    supervisor_process_slots,
)
from .errors import RuntimeAdmissionError, RuntimeIntegrityError
from .events import RuntimeEvent
from .external_artifact import ExternalArtifactStore
from .graph import DagSpec
from .identity import (
    AuditEnvironmentManifest,
    CacheCompatibilityMode,
    CacheCompatibilityProfile,
    ExecutionIdentity,
    derive_run_id,
)
from .liveness import RuntimeLiveness
from .node_attempt_executor import (
    NodeAttemptExecutor,
    RunExecutionContext,
    _resource_lease_cleanup,
    decode_outputs,
    node_inputs,
    require_adapter_code_identity,
)
from .operator_definitions import build_mainline_operator_manifest
from .operator_registry import NODE_IDENTITY_PROJECTION_CURRENT
from .operator_runtime import (
    RuntimeCompletionMetadata,
    RuntimeNodeContext,
    RuntimeNodeOutputs,
    RuntimeNodeValue,
)
from .project_node_runner import ProjectNodeRunner
from .reconciliation import CheckpointReconciler, prepare_run_record
from .resource_governor import ResourceVector
from .scheduler import (
    ExecutionMode,
    ReservationLedger,
    ResourceCapacity,
    require_node_capacity,
)
from .state import RuntimeProjection
from .store import OPERATOR_DAG_RUN_VERSION, EventStore

if TYPE_CHECKING:
    from .resource_pool import ResourceGovernor, ResourceLease


class RuntimeExecutionService:
    """按 Typed DAG 管理正式节点状态、重试、checkpoint 和外部工件引用。"""

    def __init__(
        self,
        *,
        audit_environment: AuditEnvironmentManifest,
        numerical_backend_names: tuple[str, ...],
        resource_capacity: ResourceCapacity | None = None,
        resource_governor: ResourceGovernor | None = None,
        local_process_slots: int | None = None,
        resource_timeout_seconds: float | None = None,
        no_node_timeout: bool = False,
        no_temp_limit: bool = False,
        project_registry: AdmittedProjectOperatorRegistry | None = None,
        project_parameters_by_node: Mapping[str, Mapping[str, object]] | None = None,
        result_table_requirements_by_node: Mapping[
            str, tuple[Mapping[str, str], ...]
        ] | None = None,
    ) -> None:
        self.audit_environment = audit_environment
        self.numerical_backend_names = numerical_backend_names
        self.resource_capacity = resource_capacity
        if resource_governor is not None and (
            resource_timeout_seconds is None or resource_timeout_seconds <= 0
        ):
            raise ValueError("启用资源治理时必须显式提供正数 timeout")
        if local_process_slots is not None and (
            type(local_process_slots) is not int or local_process_slots <= 0 or resource_governor is not None
        ):
            raise ValueError("单机进程容量必须为正整数，且不能与共享资源池并用")
        self.resource_governor = resource_governor
        self.local_process_slots = local_process_slots
        self.resource_timeout_seconds = resource_timeout_seconds
        self.no_temp_limit = no_temp_limit
        self.no_node_timeout = no_node_timeout
        self.project_registry = project_registry
        self.project_parameters_by_node = {
            key: dict(value)
            for key, value in (project_parameters_by_node or {}).items()
        }
        self.result_table_requirements_by_node = {
            node_id: tuple(dict(item) for item in requirements)
            for node_id, requirements in (
                result_table_requirements_by_node or {}
            ).items()
        }
        self._definitions = {
            item.implementation_ref.implementation_id: item
            for item in build_mainline_operator_manifest().definitions
        }
        self._project_runner = ProjectNodeRunner(
            project_registry=self.project_registry,
            project_parameters_by_node=self.project_parameters_by_node,
        )

    _inputs = staticmethod(node_inputs)
    _decode_outputs = staticmethod(decode_outputs)
    _open_reuse_sources = staticmethod(CheckpointReconciler.open_reuse_sources)

    def _checkpoint_reconciler(self) -> CheckpointReconciler:
        return CheckpointReconciler(
            audit_environment=self.audit_environment,
            identity=self._identity,
            inputs=self._inputs,
            decode_outputs=self._decode_outputs,
            validate_outputs=self._validate_outputs,
            write_record=self._write_record,
            record_status=self._status,
        )

    def prepare_rerun_from(
        self,
        *,
        dag: DagSpec,
        parent_run_root: str | Path,
        child_run_root: str | Path,
        project_id: str,
        root_seed: int,
        fixed_clock: str,
        mode: ExecutionMode,
        node_id: str,
    ) -> dict[str, object]:
        """复验并把目标节点之前的 checkpoint/外部对象导入独立 child。"""
        return self._checkpoint_reconciler().prepare_rerun_from(
            dag=dag, parent_run_root=parent_run_root, child_run_root=child_run_root, project_id=project_id,
            root_seed=root_seed, fixed_clock=fixed_clock, mode=mode, node_id=node_id,
        )

    def retry_node(self, **kwargs) -> dict[str, object]:
        node_id = kwargs.pop("node_id")
        return self.execute(**kwargs, resume=True, retry_node_id=node_id)

    def inspect_checkpoints(
        self,
        *,
        dag: DagSpec,
        run_root: str | Path,
        root_seed: int,
        fixed_clock: str,
    ) -> dict[str, dict[str, object]]:
        return self._checkpoint_reconciler().inspect_checkpoints(
            dag=dag, run_root=run_root, root_seed=root_seed, fixed_clock=fixed_clock,
        )

    def _reuse_cross_run_checkpoint(self, **kwargs):
        return self._checkpoint_reconciler().reuse_cross_run_checkpoint(**kwargs)

    def _reconcile_success(self, events, run_id, node_id, node_execution_id):
        return self._checkpoint_reconciler().reconcile_success(events, run_id, node_id, node_execution_id)

    def execute(
        self,
        *,
        dag: DagSpec,
        environment: object,
        run_root: str | Path,
        project_id: str,
        root_seed: int,
        fixed_clock: str,
        mode: ExecutionMode = ExecutionMode.DETERMINISTIC_SERIAL,
        workers: int = 1,
        resume: bool = False,
        retry_node_id: str | None = None,
        process_slots_by_node: Mapping[str, int] | None = None,
        parent_run_id: str | None = None,
        rerun_from_node: str | None = None,
        recovery_plan_hash: str | None = None,
        reuse_run_roots: tuple[str | Path, ...] = (),
        node_identity_projection: str = NODE_IDENTITY_PROJECTION_CURRENT,
        owner: RuntimeLiveness | None = None,
        projection_sink: Callable[[RuntimeProjection], None] | None = None,
    ) -> dict[str, object]:
        if not isinstance(mode, ExecutionMode) or type(workers) is not int or workers < 1:
            raise RuntimeAdmissionError("执行 mode/workers 无效")
        if mode == ExecutionMode.DETERMINISTIC_SERIAL and workers != 1:
            raise RuntimeAdmissionError("deterministic_serial 必须使用 workers=1")
        if mode != ExecutionMode.DETERMINISTIC_SERIAL:
            if self.resource_capacity is None:
                raise RuntimeAdmissionError("并行执行必须显式提供总资源容量")
            require_spawn_environment(environment)
        owns_lifetime = owner is None
        run_id = derive_run_id(
            dag, dag.dag_id,
            DeterminismContext(root_seed, datetime.fromisoformat(fixed_clock)),
            mode.value, audit_manifest_digest=self.audit_environment.manifest_digest,
            project_id=project_id, parent_run_id=parent_run_id,
        )
        if owner is None:
            owner = RuntimeLiveness(run_root, run_id=run_id, phase="starting").start()
        else:
            owner.bind_run(run_root, run_id)
        try:
            with ExitStack() as session:
                supervisor_memory_bytes = (
                    supervisor_memory_reserve() if mode != ExecutionMode.DETERMINISTIC_SERIAL else 0
                )
                run_lease = None
                if mode != ExecutionMode.DETERMINISTIC_SERIAL and self.resource_governor is not None:
                    capacity = self.resource_capacity
                    total_process_slots = self.resource_governor.config.capacity.process_slots
                    run_vector = ResourceVector(capacity.memory_bytes, capacity.cpu_slots,
                                                capacity.temp_bytes, total_process_slots)
                    if not run_vector.fits_within(self.resource_governor.config.capacity):
                        raise RuntimeAdmissionError("本次运行容量超过共享资源池")
                    run_lease = self.resource_governor.acquire(
                        owner_id=f"{project_id}/{run_id}/supervisor",
                        vector=run_vector,
                        timeout_seconds=float(self.resource_timeout_seconds),
                    )
                    session.enter_context(_resource_lease_cleanup(self.resource_governor, run_lease))
                    session.enter_context(self.resource_governor.maintained_lease(run_lease))
                events = session.enter_context(EventStore(run_root).writer_session())
                record = self._execute(
                    dag=dag,
                    environment=environment,
                    run_root=run_root,
                    project_id=project_id,
                    root_seed=root_seed,
                    fixed_clock=fixed_clock,
                    mode=mode,
                    workers=workers,
                    resume=resume,
                    retry_node_id=retry_node_id,
                    process_slots_by_node=process_slots_by_node,
                    parent_run_id=parent_run_id,
                    rerun_from_node=rerun_from_node,
                    recovery_plan_hash=recovery_plan_hash,
                    reuse_run_roots=reuse_run_roots,
                    node_identity_projection=node_identity_projection,
                    owner=owner,
                    events=events,
                    supervisor_memory_bytes=supervisor_memory_bytes,
                    run_lease=run_lease,
                )
                if projection_sink is not None and record["status"] == "succeeded":
                    projection_sink(events.replay())
                return record
        finally:
            if owns_lifetime:
                owner.stop()

    def _execute(
        self,
        *,
        dag: DagSpec,
        environment: object,
        run_root: str | Path,
        project_id: str,
        root_seed: int,
        fixed_clock: str,
        mode: ExecutionMode = ExecutionMode.DETERMINISTIC_SERIAL,
        workers: int = 1,
        resume: bool = False,
        retry_node_id: str | None = None,
        process_slots_by_node: Mapping[str, int] | None = None,
        parent_run_id: str | None = None,
        rerun_from_node: str | None = None,
        recovery_plan_hash: str | None = None,
        reuse_run_roots: tuple[str | Path, ...] = (),
        node_identity_projection: str = NODE_IDENTITY_PROJECTION_CURRENT,
        owner: RuntimeLiveness,
        events: EventStore,
        supervisor_memory_bytes: int = 0,
        run_lease: ResourceLease | None = None,
    ) -> dict[str, object]:
        root = Path(run_root).resolve()
        root.mkdir(parents=True, exist_ok=True)
        record_path = root / "operator-dag-run.json"
        if record_path.exists() and not resume:
            raise RuntimeIntegrityError("operator DAG run 已存在；必须显式 resume")
        context = DeterminismContext(root_seed, datetime.fromisoformat(fixed_clock))
        parallel = mode != ExecutionMode.DETERMINISTIC_SERIAL
        spawn_environment = require_spawn_environment(environment) if parallel else None
        process_slots, process_capacity, effective_budgets, reservation_budgets, resource_ledger = (
            self._resource_limits(
                dag, mode, workers, process_slots_by_node=process_slots_by_node,
                supervisor_memory_bytes=supervisor_memory_bytes,
            )
        )
        governance_hash = (
            None
            if self.resource_governor is None
            else self.resource_governor.identity_hash
        )
        run_id = derive_run_id(
            dag,
            dag.dag_id,
            context,
            mode.value,
            audit_manifest_digest=self.audit_environment.manifest_digest,
            project_id=project_id,
            parent_run_id=parent_run_id,
        )
        checkpoints = CheckpointStore(root)
        verification_session = RunScopedArtifactVerification(run_id)
        external = ExternalArtifactStore(
            root / "external-artifacts",
            verification_session=verification_session,
        )
        base_record, reuse_sources = prepare_run_record(
            dag=dag, events=events, record_path=record_path, run_id=run_id, project_id=project_id,
            root_seed=root_seed, fixed_clock=fixed_clock, mode=mode, workers=workers, resume=resume,
            retry_node_id=retry_node_id, parent_run_id=parent_run_id, rerun_from_node=rerun_from_node,
            recovery_plan_hash=recovery_plan_hash, node_identity_projection=node_identity_projection,
            reuse_run_roots=reuse_run_roots, audit_environment=self.audit_environment,
            process_slots=process_slots, resource_capacity=self.resource_capacity,
            local_process_slots=self.local_process_slots, resource_governor=self.resource_governor,
            governance_hash=governance_hash, record_status=self._status, write_record=self._write_record,
        )
        owner.start_dag_progress(len(dag.nodes))
        outputs: dict[str, RuntimeNodeOutputs] = {}
        reused: list[str] = []
        run = RunExecutionContext(
            root=root, record_path=record_path, base_record=base_record, run_id=run_id,
            project_id=project_id, dag=dag, environment=environment, determinism=context,
            audit_environment=self.audit_environment, root_seed=root_seed, fixed_clock=fixed_clock,
            mode=mode, workers=workers, spawn_environment=spawn_environment, retry_node_id=retry_node_id,
            events=events, checkpoints=checkpoints, external=external, verification_session=verification_session,
            reuse_sources=reuse_sources, project_runner=self._project_runner,
            reconciler=self._checkpoint_reconciler(), owner=owner, process_slots=process_slots,
            local_process_slots=self.local_process_slots,
            memory_capacity=self.resource_capacity.memory_bytes if self.resource_capacity is not None else None,
            effective_budgets=effective_budgets, reservation_budgets=reservation_budgets,
            resource_ledger=resource_ledger, resource_governor=self.resource_governor,
            resource_timeout_seconds=self.resource_timeout_seconds, run_lease=run_lease,
        )
        executor = NodeAttemptExecutor(
            run, definitions=self._definitions, identity=self._identity, validate_outputs=self._validate_outputs,
            record_status=self._status, write_record=self._write_record, outputs=outputs, reused=reused,
        )
        if parallel:
            try:
                drive_dag(
                    dag=dag, task=executor.execute_node, outputs=outputs, mode=mode,
                    workers=min(workers, self.resource_capacity.max_workers),
                    ledger=resource_ledger, budgets=reservation_budgets,
                    process_slots=process_slots, process_capacity=process_capacity,
                    exclusive=executor.is_exclusive, memory_capacity=self.resource_capacity.memory_bytes,
                    supervisor_memory_bytes=supervisor_memory_bytes,
                )
            except BaseException:
                state = events.replay()
                status = "failed" if "exhausted" in state.node_statuses.values() else "paused"
                if state.run_status == "running":
                    self._status(events, run_id, "run", status,
                                 command_id=f"run:{status}:parallel:{events.event_count}")
                    self._write_record(record_path, {**base_record, "status": status})
                raise
        else:
            for topological_level, node_id in enumerate(dag.topological_order()):
                for _ in executor.execute_node(topological_level, node_id):
                    raise RuntimeIntegrityError("串行节点不能生成 spawn 请求")
        result = {
            **base_record,
            "status": "succeeded",
            "reused_nodes": reused,
            "outputs": {
                node_id: {
                    port: value.artifact_ref.to_dict()
                    for port, value in node_outputs.values.items()
                }
                for node_id, node_outputs in sorted(outputs.items())
            },
            "node_completion_metadata": {
                node_id: node_outputs.completion_metadata.to_dict()
                for node_id, node_outputs in sorted(outputs.items())
                if node_outputs.completion_metadata is not None
            },
            "completion_metadata": RuntimeCompletionMetadata.merge(
                {
                    node_id: node_outputs.completion_metadata
                    for node_id, node_outputs in outputs.items()
                    if node_outputs.completion_metadata is not None
                }
            ).to_dict(),
            "event_chain_head": events.chain_head,
        }
        def persist_completion(event: RuntimeEvent) -> None:
            result["event_chain_head"] = event.event_hash
            self._write_record(record_path, result)

        if events.run_status != "succeeded":
            events.append(
                run_id, "run_status_changed", {"status": "succeeded"},
                command_id="run:succeeded", before_append=persist_completion,
            )
        else:
            self._write_record(record_path, result)
        return result

    def _resource_limits(
        self, dag: DagSpec, mode: ExecutionMode, workers: int, *,
        process_slots_by_node: Mapping[str, int] | None, supervisor_memory_bytes: int,
    ) -> tuple[
        dict[str, int], int, dict[str, ResourceBudget], dict[str, ResourceBudget], ReservationLedger | None,
    ]:
        parallel = mode != ExecutionMode.DETERMINISTIC_SERIAL
        process_slots = dict(process_slots_by_node or {})
        if set(process_slots) - {node.node_id for node in dag.nodes} or any(
            type(value) is not int or value <= 0 for value in process_slots.values()
        ):
            raise RuntimeIntegrityError("节点 process slots 配置无效")
        if parallel:
            process_slots = {
                node.node_id: max(process_slots.get(node.node_id, 1), spawn_base_process_slots())
                if node.implementation_id in self._definitions else process_slots.get(node.node_id, 1)
                for node in dag.nodes
            }
        process_capacity = (
            self.resource_governor.config.capacity.process_slots - supervisor_process_slots()
            if self.resource_governor is not None
            else self.local_process_slots - (supervisor_process_slots() if parallel else 0)
            if self.local_process_slots is not None
            else workers * max(process_slots.values(), default=1)
        )
        if (parallel or self.local_process_slots is not None) and any(
            value > process_capacity for value in process_slots.values()
        ):
            raise RuntimeAdmissionError("节点计算进程树超过运行进程总容量")
        effective_budgets = {
            node.node_id: _effective_resource_budget(
                node.resource_budget,
                capacity=self.resource_capacity,
                node_id=node.node_id,
                no_node_timeout=self.no_node_timeout,
                no_temp_limit=self.no_temp_limit,
            )
            for node in dag.nodes
        }
        if parallel and any(budget.memory_bytes + supervisor_memory_bytes > self.resource_capacity.memory_bytes
                            for budget in effective_budgets.values()):
            raise RuntimeAdmissionError("节点声明预算加 Supervisor 驻留内存超过运行总容量")
        reservation_budgets = {
            node.node_id: _reservation_budget(
                effective_budgets[node.node_id],
                process_slots=process_slots.get(node.node_id, 1),
            )
            for node in dag.nodes
        }
        resource_ledger = (
            None
            if self.resource_capacity is None
            else ReservationLedger(self.resource_capacity, mode)
        )
        if resource_ledger is not None:
            for node in dag.nodes:
                resource_ledger.require_single_node_admission(node.resource_budget, node_id=node.node_id)
            for node_id, budget in reservation_budgets.items():
                resource_ledger.require_single_node_admission(budget, node_id=node_id)

        return process_slots, process_capacity, effective_budgets, reservation_budgets, resource_ledger

    def _identity(
        self,
        node: NodeSpec,
        inputs: tuple[ArtifactRef, ...],
        context: DeterminismContext,
    ) -> tuple[ExecutionIdentity, CheckpointExpectation]:
        definition = self._definitions.get(node.implementation_id)
        strict_audit = strict_cache_identity()
        semantic = not strict_audit
        if definition is not None:
            implementation = definition.implementation_ref
            require_adapter_code_identity(definition)
            implementation_id = implementation.implementation_id
            implementation_digest = implementation.code_hash
            definition_digest = definition.definition_hash
            audit_implementation_digest = definition_digest
            mode = CacheCompatibilityMode(definition.cache_compatibility_mode)
            if definition.name == "research.model.locked-holdout":
                semantic = False
            if not semantic:
                mode = CacheCompatibilityMode.BYTE_EXACT
            if semantic:
                from .operator_definition_factory import (
                    semantic_implementation_code_hash,
                )

                payload = definition.payload()
                for field in ("operator_spec", "implementation_ref", "runtime_adapter_ref"):
                    payload[field].pop("code_hash")
                payload["operator_spec"].pop("spec_hash")
                definition_digest = typed_canonical_hash(payload)
                implementation_digest = typed_canonical_hash({
                    "framework_semantic_version": FRAMEWORK_SEMANTIC_VERSION,
                    "implementation_id": implementation_id,
                    "semantic_code_hash": semantic_implementation_code_hash(implementation),
                })
        else:
            registry = self.project_registry
            if registry is None:
                raise RuntimeIntegrityError(
                    f"正式 Runtime 缺少已准入项目实现: {node.implementation_id}"
                )
            token = registry.project_token_by_implementation(node.implementation_id)
            if token is None:
                raise RuntimeIntegrityError(
                    f"正式 Runtime 缺少已准入项目实现: {node.implementation_id}"
                )
            implementation_id = token.implementation_id
            definition_digest = token.manifest.operator_spec.spec_hash
            _, identity = self._project_runner.project_token_and_identity(
                node.implementation_id
            )
            implementation_digest = identity.identity_hash
            audit_implementation_digest = implementation_digest
            mode = CacheCompatibilityMode.BYTE_EXACT
            if semantic and token.manifest.lean_algorithm is not None:
                bundle_hash = token.manifest.cache_bundle_hash()
                definition_digest = typed_canonical_hash(token.manifest.cache_operator_spec())
                implementation_id = f"project.operator.{bundle_hash[:32]}"
                implementation_digest = typed_canonical_hash({
                    "framework_semantic_version": FRAMEWORK_SEMANTIC_VERSION,
                    "bundle_hash": bundle_hash,
                })
            else:
                semantic = False
        if semantic and mode is CacheCompatibilityMode.BYTE_EXACT:
            mode = CacheCompatibilityMode.SEMANTIC
        profile = CacheCompatibilityProfile.from_audit(
            self.audit_environment,
            mode=mode,
            implementation_digest=implementation_digest,
            numerical_backend_names=self.numerical_backend_names
            if mode is CacheCompatibilityMode.NUMERICAL
            else (),
        )
        identity = ExecutionIdentity.build(
            node=node if implementation_id == node.implementation_id else replace(
                node, implementation_id=implementation_id
            ),
            inputs=inputs,
            context=context,
            policy_payload={"configuration_hash": node.configuration_hash},
            audit_manifest=self.audit_environment,
            cache_profile=profile,
            operator_definition_digest=definition_digest,
            audit_implementation_digest=audit_implementation_digest,
        )
        return identity, CheckpointExpectation(
            identity.node_execution_id,
            inputs,
            implementation_id,
            implementation_digest,
            definition_digest,
            profile.profile_digest,
        )

    def _validate_outputs(
        self,
        node: NodeSpec,
        outputs: RuntimeNodeOutputs,
    ) -> None:
        expected = dict(node.output_types)
        actual = {
            port: value.artifact_ref.artifact_type
            for port, value in outputs.values.items()
        }
        if actual != expected:
            raise RuntimeIntegrityError(
                f"节点 {node.node_id} 输出端口或 artifact type 不匹配"
            )
        for requirement in self.result_table_requirements_by_node.get(
            node.node_id, ()
        ):
            port = requirement["source_port"]
            value = outputs.values.get(port)
            if value is None or value.external_commit is None:
                raise RuntimeIntegrityError(
                    f"ResultSpec 表 {requirement['table_id']} 要求外部 Parquet 输出: "
                    f"{node.node_id}/{port}"
                )
            prefix = f"{requirement['path_prefix'].strip('/')}/"
            matched = tuple(
                path
                for path in value.external_commit.files
                if path.startswith(prefix) and path.endswith(".parquet")
            )
            if matched:
                continue
            available = tuple(
                path
                for path in value.external_commit.files
                if path.endswith(".parquet")
            )
            raise RuntimeIntegrityError(
                f"ResultSpec 表 {requirement['table_id']} 未匹配正式 Parquet 前缀 "
                f"{requirement['path_prefix']!r}; 可用 Parquet: {list(available[:20])}"
            )

    @staticmethod
    def _status(
        store: EventStore,
        run_id: str,
        scope: str,
        status: str,
        *,
        command_id: str,
        node_id: str | None = None,
        attempt_id: str | None = None,
        details: Mapping[str, object] | None = None,
    ) -> RuntimeEvent:
        payload = {"status": status}
        if details:
            payload.update(details)
        return store.append(
            run_id,
            f"{scope}_status_changed",
            payload,
            command_id=command_id,
            node_id=node_id,
            attempt_id=attempt_id,
        )

    @staticmethod
    def _write_record(path: Path, payload: Mapping[str, object]) -> None:
        temporary = path.with_suffix(".tmp")
        temporary.write_text(canonical_json(dict(payload)), encoding="utf-8")
        temporary.replace(path)


def _reservation_budget(
    budget: ResourceBudget,
    *,
    process_slots: int,
) -> ResourceBudget:
    """保持节点声明的 CPU/内存/scratch 包络；进程槽单独治理。"""

    if type(process_slots) is not int or process_slots <= 0:
        raise RuntimeIntegrityError("节点进程槽声明无效")
    return budget


def _effective_resource_budget(
    budget: ResourceBudget,
    *,
    capacity: ResourceCapacity | None,
    node_id: str | None = None,
    no_node_timeout: bool = False,
    no_temp_limit: bool = False,
) -> ResourceBudget:
    """验证节点容量；显式无限时运行以0记录累计时长上限。"""

    if no_temp_limit:
        budget = replace(budget, temp_bytes=None)
    if no_node_timeout:
        budget = replace(budget, wall_seconds=0)
    if capacity is None:
        return budget
    require_node_capacity(budget, capacity, node_id=node_id)
    return budget


__all__ = [
    "OPERATOR_DAG_RUN_VERSION",
    "RuntimeExecutionService",
    "RuntimeNodeContext",
    "RuntimeNodeOutputs",
    "RuntimeNodeValue",
]
