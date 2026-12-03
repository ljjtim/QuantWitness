"""检查点复验、跨运行复用与中断状态对账。"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Mapping

from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification,
)

from .artifacts import CheckpointExpectation
from .checkpoint import CheckpointStore
from .contracts import DeterminismContext, NodeSpec
from .diagnostics import read_finalize_status, safe_error_summary
from .errors import RuntimeIntegrityError
from .external_artifact import ExternalArtifactStore
from .graph import DagSpec
from .identity import AuditEnvironmentManifest, ExecutionIdentity, derive_run_id
from .operator_registry import NODE_IDENTITY_PROJECTION_CURRENT
from .operator_runtime import RuntimeNodeOutputs, RuntimeNodeValue
from .recovery import plan_rerun_from
from .scheduler import ExecutionMode, ResourceCapacity
from .store import OPERATOR_DAG_RUN_VERSION, EventStore

if TYPE_CHECKING:
    from .resource_pool import ResourceGovernor

CheckpointSource = tuple[Path, str, CheckpointStore, ExternalArtifactStore]


class CheckpointReconciler:
    """按服务已冻结的身份与产物合同处理检查点。"""

    def __init__(
        self,
        *,
        audit_environment: AuditEnvironmentManifest,
        identity: Callable,
        inputs: Callable,
        decode_outputs: Callable,
        validate_outputs: Callable,
        write_record: Callable,
        record_status: Callable,
    ) -> None:
        self.audit_environment = audit_environment
        self._identity = identity
        self._inputs = inputs
        self._decode_outputs = decode_outputs
        self._validate_outputs = validate_outputs
        self._write_record = write_record
        self._status = record_status

    @staticmethod
    def open_reuse_sources(
        roots: tuple[str | Path, ...],
        *,
        target_root: Path,
        node_identity_projection: str,
    ) -> tuple[CheckpointSource, ...]:
        if not roots:
            return ()
        if node_identity_projection != NODE_IDENTITY_PROJECTION_CURRENT:
            raise RuntimeIntegrityError("跨运行复用只接受现行节点局部身份计划")
        sources = []
        seen: set[Path] = set()
        for raw_root in roots:
            source_root = Path(raw_root).resolve(strict=True)
            if source_root in seen:
                raise RuntimeIntegrityError("跨运行复用来源不得重复")
            seen.add(source_root)
            if (
                source_root == target_root
                or source_root in target_root.parents
                or target_root in source_root.parents
            ):
                raise RuntimeIntegrityError("跨运行复用来源与目标 run 不得相同或相互包含")
            projection = EventStore(source_root).replay()
            try:
                record = json.loads(
                    (source_root / "operator-dag-run.json").read_text(encoding="utf-8")
                )
            except (OSError, json.JSONDecodeError) as exc:
                raise RuntimeIntegrityError("跨运行复用来源 run record 无法读取") from exc
            finalize = read_finalize_status(source_root)
            if (
                record.get("contract_version") != OPERATOR_DAG_RUN_VERSION
                or record.get("status") != "succeeded"
                or record.get("node_identity_projection")
                != NODE_IDENTITY_PROJECTION_CURRENT
                or projection.run_status != "succeeded"
                or projection.run_id != record.get("run_id")
                or projection.chain_head != record.get("event_chain_head")
                or finalize.get("status") != "succeeded"
                or finalize.get("result_published") is not True
            ):
                raise RuntimeIntegrityError("跨运行复用来源不是现行身份下已发布 Result 的成功 run")
            run_id = record.get("run_id")
            if not isinstance(run_id, str) or not run_id:
                raise RuntimeIntegrityError("跨运行复用来源 run_id 无效")
            sources.append(
                (
                    source_root,
                    run_id,
                    CheckpointStore(source_root, create=False),
                    ExternalArtifactStore(
                        source_root / "external-artifacts", create=False
                    ),
                )
            )
        return tuple(sources)

    def load_committed_outputs(
        self, *, events: EventStore, node: NodeSpec, expectation: CheckpointExpectation,
        checkpoints: CheckpointStore, external: ExternalArtifactStore,
    ) -> RuntimeNodeOutputs | None:
        node_id = node.node_id
        checkpoint_path = checkpoints.checkpoints_root / expectation.node_execution_id
        if (
            (
                events.node_status(node_id) == "succeeded"
                or any(
                    event.kind == "checkpoint_committed" and event.node_id == node_id
                    and event.payload.get("node_execution_id") == expectation.node_execution_id
                    for event in events.events_for_node(node_id)
                )
            )
            and not (checkpoint_path / "COMMITTED").is_file()
        ):
            raise RuntimeIntegrityError(f"已提交节点 checkpoint 缺少提交标记: {node_id}")
        if checkpoint_path.exists() and (checkpoint_path / "COMMITTED").is_file():
            manifest = checkpoints.verify(expectation)
            node_outputs = self._decode_outputs(
                (checkpoint_path / manifest.content_path).read_bytes(), external,
            )
            self._validate_outputs(node, node_outputs)
            if dict(manifest.outputs) != dict(node_outputs.artifact_refs):
                raise RuntimeIntegrityError(f"节点 {node_id} checkpoint outputs 与内容引用不一致")
            return node_outputs
        return None

    def reuse_cross_run_checkpoint(
        self,
        *,
        node: NodeSpec,
        expectation: CheckpointExpectation,
        identity: ExecutionIdentity,
        sources: tuple[
            tuple[Path, str, CheckpointStore, ExternalArtifactStore], ...
        ],
        target_checkpoints: CheckpointStore,
        target_external: ExternalArtifactStore,
        root_seed: int,
        fixed_clock: str,
        require_same_audit_identity: bool = False,
    ):
        for _source_root, source_run_id, source_checkpoints, source_external in sources:
            checkpoint_path = (
                source_checkpoints.checkpoints_root / expectation.node_execution_id
            )
            if not checkpoint_path.exists():
                continue
            # 源工件只在本次解码和复制之间共享验证，不沿用来源运行的信任。
            source_external = ExternalArtifactStore(
                source_external.root, create=False,
                verification_session=RunScopedArtifactVerification(source_run_id),
            )
            manifest = source_checkpoints.verify(expectation)
            if require_same_audit_identity and manifest.execution_identity_digest != identity.identity_digest:
                raise RuntimeIntegrityError(f"节点 {node.node_id} 的来源审计身份发生变化")
            source_outputs = self._decode_outputs(
                (checkpoint_path / manifest.content_path).read_bytes(),
                source_external,
            )
            self._validate_outputs(node, source_outputs)
            if dict(manifest.outputs) != dict(source_outputs.artifact_refs):
                raise RuntimeIntegrityError(
                    f"节点 {node.node_id} 跨运行 checkpoint outputs 与内容引用不一致"
                )
            imported_values = {}
            for port, value in source_outputs.values.items():
                if value.external_commit is None:
                    imported_values[port] = value
                    continue
                imported_values[port] = RuntimeNodeValue.external(
                    target_external.import_verified(
                        source_external,
                        value.external_commit,
                    )
                )
            imported_outputs = RuntimeNodeOutputs(
                imported_values,
                completion_metadata=source_outputs.completion_metadata,
            )
            target_checkpoints.commit_bytes(
                expectation=expectation,
                attempt_id=(
                    f"reuse-{expectation.node_execution_id[:16]}-{source_run_id[:12]}"
                ),
                content=imported_outputs.checkpoint_bytes(),
                outputs=imported_outputs.artifact_refs,
                audit_environment_digest=self.audit_environment.manifest_digest,
                execution_identity_digest=identity.identity_digest,
                root_seed=root_seed,
                fixed_clock=fixed_clock,
            )
            return source_run_id, manifest, imported_outputs
        return None

    def inspect_checkpoints(
        self,
        *,
        dag: DagSpec,
        run_root: str | Path,
        root_seed: int,
        fixed_clock: str,
    ) -> dict[str, dict[str, object]]:
        """用正式恢复身份只读复验各节点 checkpoint。"""

        root = Path(run_root).resolve()
        events = EventStore(root).read_events()
        committed_by_node = {
            event.node_id: str(event.payload["node_execution_id"])
            for event in events
            if event.kind == "checkpoint_committed"
            and event.node_id is not None
            and isinstance(event.payload.get("node_execution_id"), str)
        }
        checkpoints_root = root / "checkpoints"
        context = DeterminismContext(root_seed, datetime.fromisoformat(fixed_clock))
        values: dict[str, RuntimeNodeOutputs] = {}
        result: dict[str, dict[str, object]] = {}
        node_map = {node.node_id: node for node in dag.nodes}
        for topological_level, node_id in enumerate(dag.topological_order()):
            node = node_map[node_id]
            incoming_nodes = {
                edge.source_node
                for edge in dag.edges
                if edge.target_node == node_id
            }
            unavailable = sorted(incoming_nodes - set(values))
            if unavailable:
                result[node_id] = {
                    "status": "unavailable",
                    "reusable": False,
                    "reason": f"上游 checkpoint 不可复用: {', '.join(unavailable)}",
                }
                continue
            try:
                inputs = self._inputs(dag, node, values)
                _, expectation = self._identity(
                    node,
                    tuple(
                        value.artifact_ref
                        for _, value in sorted(inputs.items())
                    ),
                    context,
                )
                expected_path = checkpoints_root / expectation.node_execution_id
                candidate_id = (
                    expectation.node_execution_id
                    if expected_path.is_dir()
                    else committed_by_node.get(node_id)
                )
                if candidate_id is None:
                    result[node_id] = {
                        "status": "missing",
                        "reusable": False,
                        "reason": "没有已提交 checkpoint",
                    }
                    continue
                if not checkpoints_root.is_dir():
                    raise RuntimeIntegrityError("只读 checkpoint store 缺少 checkpoints 目录")
                checkpoints = CheckpointStore(root, create=False)
                manifest = checkpoints.verify_stored(candidate_id)
                manifest.require_expectation(expectation)
                external = ExternalArtifactStore(
                    root / "external-artifacts", create=False
                )
                checkpoint_path = checkpoints.checkpoints_root / candidate_id
                node_outputs = self._decode_outputs(
                    (checkpoint_path / manifest.content_path).read_bytes(),
                    external,
                )
                self._validate_outputs(node, node_outputs)
                if dict(manifest.outputs) != dict(node_outputs.artifact_refs):
                    raise RuntimeIntegrityError(
                        f"节点 {node_id} checkpoint outputs 与内容引用不一致"
                    )
                values[node_id] = node_outputs
                result[node_id] = {
                    "status": "reusable",
                    "reusable": True,
                    "reason": "checkpoint 通过当前恢复身份和内容复验",
                }
            except (OSError, ValueError, RuntimeIntegrityError) as exc:
                error = safe_error_summary(
                    exc,
                    default_error_code="runtime_checkpoint_invalid",
                )
                result[node_id] = {
                    "status": "rejected",
                    "reusable": False,
                    "reason": error["message"],
                }
        return result


    def reconcile_success(
        self,
        events: EventStore,
        run_id: str,
        node_id: str,
        node_execution_id: str,
    ) -> None:
        current = events.node_status(node_id)
        if current == "succeeded":
            return
        all_events = events.events_for_node(node_id)
        active_attempt = next(
            (
                event.attempt_id
                for event in reversed(all_events)
                if event.node_id == node_id and event.attempt_id is not None
            ),
            None,
        )
        active_status = (
            events.attempt_status(active_attempt)
            if active_attempt is not None
            else None
        )
        if current is None:
            self._status(
                events,
                run_id,
                "node",
                "pending",
                command_id=f"{node_id}:recovered-pending",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "ready",
                command_id=f"{node_id}:recovered-ready",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "waiting_for_resources",
                command_id=f"{node_id}:recovered-waiting",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "running",
                command_id=f"{node_id}:recovered-running",
                node_id=node_id,
            )
        elif current == "pending":
            self._status(
                events,
                run_id,
                "node",
                "ready",
                command_id=f"{node_id}:recovered-ready",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "waiting_for_resources",
                command_id=f"{node_id}:recovered-waiting",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "running",
                command_id=f"{node_id}:recovered-running",
                node_id=node_id,
            )
        elif current == "ready":
            self._status(
                events,
                run_id,
                "node",
                "waiting_for_resources",
                command_id=f"{node_id}:recovered-waiting",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "running",
                command_id=f"{node_id}:recovered-running",
                node_id=node_id,
            )
        elif current == "retryable_failed":
            suffix = events.event_count
            self._status(
                events,
                run_id,
                "node",
                "ready",
                command_id=f"{node_id}:recovered-ready:{suffix}",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "waiting_for_resources",
                command_id=f"{node_id}:recovered-waiting:{suffix}",
                node_id=node_id,
            )
            self._status(
                events,
                run_id,
                "node",
                "running",
                command_id=f"{node_id}:recovered-running:{suffix}",
                node_id=node_id,
            )
        elif current != "running":
            raise RuntimeIntegrityError(
                f"节点 {node_id} 不能从当前状态复用 checkpoint: {current}"
            )
        if active_status in {
            "pending",
            "admitted",
            "ready",
            "waiting_for_resources",
        }:
            raise RuntimeIntegrityError(
                f"节点 {node_id} 的 checkpoint 与 attempt 状态冲突"
            )
        if not any(
            event.kind == "checkpoint_committed"
            and event.node_id == node_id
            and event.payload.get("node_execution_id") == node_execution_id
            for event in all_events
        ):
            events.append(
                run_id,
                "checkpoint_committed",
                {"node_execution_id": node_execution_id},
                command_id=f"{node_id}:recovered-checkpoint",
                node_id=node_id,
                attempt_id=active_attempt,
            )
        if active_attempt is not None and active_status == "running":
            self._status(
                events,
                run_id,
                "attempt",
                "succeeded",
                command_id=f"{active_attempt}:recovered-succeeded",
                node_id=node_id,
                attempt_id=active_attempt,
            )
        self._status(
            events,
            run_id,
            "node",
            "succeeded",
            command_id=f"{node_id}:recovered-succeeded",
            node_id=node_id,
        )

    def recover_interrupted_attempt(
        self,
        events: EventStore,
        run_id: str,
        node_id: str,
    ) -> bool:
        """把上次进程遗留的非终态 attempt 收敛为可恢复节点。"""
        node_status = events.node_status(node_id)
        if node_status not in {"waiting_for_resources", "running"}:
            return False
        last_seq = events.event_count
        attempt_id = next(
            (
                event.attempt_id
                for event in reversed(events.events_for_node(node_id))
                if event.node_id == node_id and event.attempt_id is not None
            ),
            None,
        )
        if attempt_id is not None:
            attempt_status = events.attempt_status(attempt_id)
            if attempt_status == "running":
                terminal_status = "lost"
            elif attempt_status in {
                "pending",
                "admitted",
                "ready",
                "waiting_for_resources",
            }:
                terminal_status = "cancelled"
            else:
                raise RuntimeIntegrityError(
                    f"节点 {node_id} 的 running 状态与 attempt 终态冲突: {attempt_status}"
                )
            self._status(
                events,
                run_id,
                "attempt",
                terminal_status,
                command_id=f"{attempt_id}:recovered-{terminal_status}",
                node_id=node_id,
                attempt_id=attempt_id,
            )
        self._status(
            events,
            run_id,
            "node",
            "retryable_failed",
            command_id=f"{node_id}:recovered-retryable:{last_seq}",
            node_id=node_id,
        )
        return True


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
        parent_root = Path(parent_run_root).resolve()
        child_root = Path(child_run_root).resolve()
        if (
            parent_root == child_root
            or parent_root in child_root.parents
            or child_root in parent_root.parents
        ):
            raise RuntimeIntegrityError("rerun-from 父子 run root 不得相同或相互包含")
        parent_projection = EventStore(parent_root).replay()
        parent_record = json.loads(
            (parent_root / "operator-dag-run.json").read_text(encoding="utf-8")
        )
        if (
            parent_record.get("contract_version") != OPERATOR_DAG_RUN_VERSION
            or
            parent_record.get("status") not in {"succeeded", "failed", "cancelled"}
            or parent_projection.run_id != parent_record.get("run_id")
            or parent_projection.run_status != parent_record.get("status")
            or parent_record.get("dag") != dag.to_dict()
        ):
            raise RuntimeIntegrityError("rerun-from 父运行终态、事件链或 DAG 不一致")
        parent_run_id = str(parent_record["run_id"])
        child_run_id = derive_run_id(
            dag,
            dag.dag_id,
            DeterminismContext(root_seed, datetime.fromisoformat(fixed_clock)),
            mode.value,
            audit_manifest_digest=self.audit_environment.manifest_digest,
            parent_run_id=parent_run_id,
            project_id=project_id,
        )
        successful_nodes = frozenset(node_id for node_id, status in parent_projection.node_statuses.items() if status == "succeeded")
        preliminary = plan_rerun_from(
            dag,
            child_run_id,
            parent_run_id,
            parent_projection,
            node_id,
            verified_nodes=successful_nodes,
        )
        child_root.mkdir(parents=True, exist_ok=True)
        if any(
            (child_root / name).exists()
            for name in (
                "checkpoints",
                "events.jsonl",
                "operator-dag-run.json",
                "external-artifacts",
            )
        ):
            raise RuntimeIntegrityError("rerun-from child run 已含 Runtime 可写状态")
        parent_checkpoints = CheckpointStore(parent_root, create=False)
        verification_session = RunScopedArtifactVerification(child_run_id)
        parent_external = ExternalArtifactStore(
            parent_root / "external-artifacts", create=False,
            verification_session=verification_session,
        )
        child_checkpoints = CheckpointStore(child_root)
        child_external = ExternalArtifactStore(child_root / "external-artifacts")
        context = DeterminismContext(root_seed, datetime.fromisoformat(fixed_clock))
        values: dict[str, RuntimeNodeOutputs] = {}
        copied: list[str] = []
        node_map = {item.node_id: item for item in dag.nodes}
        for current_id in preliminary.reuse_nodes:
            node = node_map[current_id]
            inputs = self._inputs(dag, node, values)
            identity, expectation = self._identity(
                node,
                tuple(value.artifact_ref for _, value in sorted(inputs.items())),
                context,
            )
            manifest = parent_checkpoints.verify(expectation)
            checkpoint_path = (
                parent_checkpoints.checkpoints_root / expectation.node_execution_id
            )
            raw = (checkpoint_path / manifest.content_path).read_bytes()
            node_outputs = self._decode_outputs(raw, parent_external)
            imported_values = {}
            for port, value in node_outputs.values.items():
                if value.external_commit is not None:
                    value = RuntimeNodeValue.external(
                        child_external.import_verified(
                            parent_external, value.external_commit
                        )
                    )
                imported_values[port] = value
            node_outputs = RuntimeNodeOutputs(
                imported_values,
                completion_metadata=node_outputs.completion_metadata,
            )
            if any(value.external_commit is not None for value in node_outputs.values.values()):
                copied.append(current_id)
            child_checkpoints.commit_bytes(
                expectation=expectation,
                attempt_id=f"rerun-reuse-{current_id}",
                content=node_outputs.checkpoint_bytes(),
                outputs=node_outputs.artifact_refs,
                audit_environment_digest=self.audit_environment.manifest_digest,
                execution_identity_digest=identity.identity_digest,
                root_seed=root_seed,
                fixed_clock=fixed_clock,
            )
            values[current_id] = node_outputs
        plan = plan_rerun_from(
            dag,
            child_run_id,
            parent_run_id,
            parent_projection,
            node_id,
            verified_nodes=frozenset(values),
        )
        recovery = {
            **plan.to_dict(),
            "recovery_plan_hash": plan.plan_hash,
            "rerun_from_node": node_id,
            "copied_external_nodes": copied,
        }
        self._write_record(child_root / "recovery-plan.json", recovery)
        return recovery



def prepare_run_record(
    *, dag: DagSpec, events: EventStore, record_path: Path, run_id: str, project_id: str,
    root_seed: int, fixed_clock: str, mode: ExecutionMode, workers: int, resume: bool,
    retry_node_id: str | None, parent_run_id: str | None, rerun_from_node: str | None,
    recovery_plan_hash: str | None, node_identity_projection: str,
    reuse_run_roots: tuple[str | Path, ...], audit_environment: AuditEnvironmentManifest,
    process_slots: Mapping[str, int], resource_capacity: ResourceCapacity | None,
    local_process_slots: int | None, resource_governor: ResourceGovernor | None,
    governance_hash: str | None, record_status: Callable, write_record: Callable,
) -> tuple[dict[str, object], tuple[CheckpointSource, ...]]:
    """复验冻结的运行记录和事件链，完成必要的启动状态迁移。"""
    parallel = mode != ExecutionMode.DETERMINISTIC_SERIAL
    projection = events.replay()
    if projection.run_id is not None and projection.run_id != run_id:
        raise RuntimeIntegrityError("operator DAG run identity 漂移")
    base_record = {
        "contract_version": OPERATOR_DAG_RUN_VERSION,
        "status": projection.run_status or "created",
        "project_id": project_id,
        "run_id": run_id,
        "dag_id": dag.dag_id,
        "dag": dag.to_dict(),
        "root_seed": root_seed,
        "fixed_clock": fixed_clock,
        "mode": mode.value,
        "audit_environment": audit_environment.to_dict(),
        "audit_manifest_digest": audit_environment.manifest_digest,
        "reused_nodes": [],
        "outputs": {},
    }
    if parallel:
        base_record["workers"] = workers
    if node_identity_projection == NODE_IDENTITY_PROJECTION_CURRENT:
        base_record["node_identity_projection"] = node_identity_projection
    elif reuse_run_roots:
        raise RuntimeIntegrityError("旧节点身份投影不能启用跨运行复用")
    reuse_sources = CheckpointReconciler.open_reuse_sources(
        reuse_run_roots, target_root=record_path.parent,
        node_identity_projection=node_identity_projection,
    )
    if reuse_sources:
        base_record["reuse_source_run_ids"] = [
            source[1] for source in reuse_sources
        ]
    if resource_capacity is not None:
        base_record.update(
            {
                "resource_capacity": resource_capacity.to_dict(),
                "process_slots_by_node": dict(sorted(process_slots.items())),
            }
        )
    if parent_run_id is not None:
        if not rerun_from_node or not recovery_plan_hash:
            raise RuntimeIntegrityError("child run 缺少 rerun lineage")
        base_record.update(
            {
                "parent_run_id": parent_run_id,
                "rerun_from_node": rerun_from_node,
                "recovery_plan_hash": recovery_plan_hash,
            }
        )
    if local_process_slots is not None:
        base_record["local_process_slots"] = local_process_slots
    if resource_governor is not None:
        base_record.update(
            {
                "resource_governance": resource_governor.config.identity_payload,
                "resource_governance_hash": governance_hash,
            }
        )
    existing = None
    if record_path.exists():
        existing = json.loads(record_path.read_text(encoding="utf-8"))
        immutable = (
            "contract_version",
            "project_id",
            "run_id",
            "dag_id",
            "dag",
            "root_seed",
            "fixed_clock",
            "mode",
            "audit_environment",
            "audit_manifest_digest",
        )
        if parallel:
            immutable += ("workers",)
        if parent_run_id is not None:
            immutable += ("parent_run_id", "rerun_from_node", "recovery_plan_hash")
        if resource_capacity is not None:
            immutable += ("resource_capacity", "process_slots_by_node")
        if local_process_slots is not None:
            immutable += ("local_process_slots",)
        if resource_governor is not None:
            immutable += (
                "resource_governance",
                "resource_governance_hash",
            )
        if node_identity_projection == NODE_IDENTITY_PROJECTION_CURRENT:
            immutable += ("node_identity_projection",)
        if reuse_sources:
            immutable += ("reuse_source_run_ids",)
        if any(existing.get(key) != base_record[key] for key in immutable):
            raise RuntimeIntegrityError("operator DAG run record 与当前输入不一致")
    else:
        write_record(record_path, base_record)
    if projection.run_status in {None, "created", "planned"}:
        startup = (None, "created", "planned", "running")
        for status in startup[startup.index(projection.run_status) + 1:]:
            record_status(events, run_id, "run", status, command_id=f"run:{status}")
    elif projection.run_status == "paused":
        if retry_node_id is None:
            raise RuntimeIntegrityError(
                "paused run 必须通过 retry-node 指定失败节点"
            )
        record_status(
            events,
            run_id,
            "run",
            "running",
            command_id=f"run:retry:{retry_node_id}:{events.event_count}",
        )
    elif projection.run_status == "succeeded":
        if not resume:
            raise RuntimeIntegrityError("succeeded run 不允许覆盖")
        if (not isinstance(existing, Mapping)
                or existing.get("status") != "succeeded"
                or set(projection.node_statuses) != {node.node_id for node in dag.nodes}
                or any(status != "succeeded" for status in projection.node_statuses.values())):
            raise RuntimeIntegrityError("成功 Runtime 的节点终态不完整")
        # 下方只从成功 checkpoint 重建完成记录；缺失或漂移即拒绝，不启动节点。
    elif projection.run_status != "running":
        raise RuntimeIntegrityError("operator DAG run 状态不可恢复")
    return base_record, reuse_sources
