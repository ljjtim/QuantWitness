"""项目算子节点的输入投影、工作进程执行和分区交接。"""

from __future__ import annotations

from research_pipeline.platform.stage_timing import timed
import json
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import Mapping

from research_pipeline.data_plane import (
    ArtifactResolver,
    DatasetArtifactRef,
    PartitionedDatasetRef,
    QueryIRInvalidError,
    resolve_as_of_cutoff,
)
from research_pipeline.extensions import (
    AdmittedProjectOperatorRegistry,
    ProjectOperatorImplementationToken,
)
from research_pipeline.platform import canonical_json, typed_canonical_hash

from .artifact_lifecycle import AttemptArtifactLifecycle
from .contracts import ArtifactRef
from .errors import RuntimeIntegrityError
from .external_artifact import ExternalArtifactStore
from .liveness import RuntimeLiveness
from .operator_runtime import RuntimeNodeContext, RuntimeNodeOutputs, RuntimeNodeValue
from .partition_checkpoint import (
    PartitionCheckpoint,
    PartitionCheckpointExpectation,
    PartitionCheckpointStore,
)
from .project_operator_runtime import (
    ProjectRuntimeIdentity,
    ProjectRuntimeInput,
    ProjectWorkerState,
    _declared_request_ids,
    execute_project_worker_attempt,
    project_runtime_identity,
)
from .resource_governor import (
    ResourceUsageSampler,
    ResourceVector,
    _require_sampled_resources,
)


class ProjectNodeRunner:
    """使用已准入实现执行项目节点，验证输入和分区交接。"""

    def __init__(
        self,
        *,
        project_registry: AdmittedProjectOperatorRegistry | None,
        project_parameters_by_node: Mapping[str, Mapping[str, object]],
    ) -> None:
        self.project_registry = project_registry
        self.project_parameters_by_node = project_parameters_by_node

    def project_token_and_identity(
        self, implementation_id: str,
    ) -> tuple[ProjectOperatorImplementationToken, ProjectRuntimeIdentity]:
        registry = self.project_registry
        if registry is None:
            raise RuntimeIntegrityError(
                f"正式 Runtime 缺少 OperatorDefinition: {implementation_id}"
            )
        token = registry.project_token_by_implementation(implementation_id)
        if not isinstance(token, ProjectOperatorImplementationToken):
            raise RuntimeIntegrityError(
                f"正式 Runtime 缺少已准入 Python Worker 实现: {implementation_id}"
            )
        spec = token.manifest.operator_spec
        return token, project_runtime_identity(
            registry,
            spec.operator_id,
            spec.operator_version,
        )

    @timed("dispatch")
    def execute_project_node(
        self,
        *,
        node_context: RuntimeNodeContext,
        run_id: str,
        attempt_id: str,
        node_execution_id: str,
        environment: object,
        progress: RuntimeLiveness | None = None,
        lifecycle: AttemptArtifactLifecycle | None = None,
    ) -> RuntimeNodeOutputs:
        registry = self.project_registry
        if registry is None:
            raise RuntimeIntegrityError("正式 Runtime 未注入项目组合注册表")
        node = node_context.node
        token = registry.project_token_by_implementation(node.implementation_id)
        if token is None:
            raise RuntimeIntegrityError("项目实现未被当前组合注册表准入")
        project_parameters = self.project_parameters_by_node.get(node.node_id, {})
        if "strategy_declaration" in project_parameters:
            if project_parameters.get("execution_backend") != "lean":
                raise ValueError("项目策略执行后端必须显式声明lean")
            from .lean.execution import execute_lean_strategy_node
            return execute_lean_strategy_node(self, node_context=node_context, run_id=run_id,
                attempt_id=attempt_id, environment=environment)
        if "causal_plan" in project_parameters:
            from .project_causal_execution import execute_project_causal_node

            return execute_project_causal_node(
                self, node_context=node_context, run_id=run_id,
                attempt_id=attempt_id, environment=environment, progress=progress,
            )
        declared_request_ids = _declared_request_ids(project_parameters)
        project_inputs = tuple(
            self._project_input(
                port, value, node_context.external_store,
                admitted_plans=getattr(environment, "admitted_plans", {}),
                declared_request_ids=declared_request_ids,
                fixed_clock=node_context.fixed_clock,
            )
            for port, value in sorted(node_context.inputs.items())
        )
        partitioned = self._partitioned_project_dataset(project_inputs)
        if partitioned is not None:
            return self.execute_partitioned_project_node(
                node_context=node_context,
                run_id=run_id,
                attempt_id=attempt_id,
                node_execution_id=node_execution_id,
                environment=environment,
                project_inputs=project_inputs,
                dataset=partitioned,
                lifecycle=lifecycle,
            )
        result = execute_project_worker_attempt(
            registry=registry,
            implementation_id=node.implementation_id,
            node_id=node.node_id,
            run_id=run_id,
            attempt_id=attempt_id,
            attempt_root=node_context.work_dir,
            inputs=project_inputs,
            parameters=project_parameters,
            fixed_clock=node_context.fixed_clock,
            root_seed=node_context.root_seed,
            budget=node_context.remaining_resource_budget(),
            resource_check=node_context.remaining_resource_budget,
            process_slots=node_context.process_slots,
        )
        self._verify_project_request_consumption(
            project_inputs, result.request_traces,
            project_parameters,
        )
        values = {}
        for output in result.outputs:
            values[output.port] = RuntimeNodeValue.external(
                self._commit_project_worker_output(
                    node_context.external_store,
                    output,
                )
            )
        if lifecycle is not None and result.state is None:
            for output in result.outputs:
                lifecycle.register_worker(
                    output, values[output.port].external_commit,
                    worker_exited=result.process_cleanup_status == "complete",
                )
        return RuntimeNodeOutputs(values)

    @timed("dispatch")
    def execute_partitioned_project_node(
        self,
        *,
        node_context: RuntimeNodeContext,
        run_id: str,
        attempt_id: str,
        node_execution_id: str,
        environment: object,
        project_inputs: tuple[ProjectRuntimeInput, ...],
        dataset: PartitionedDatasetRef,
        lifecycle: AttemptArtifactLifecycle | None = None,
    ) -> RuntimeNodeOutputs:
        """由 Supervisor 逐月运行项目算子，并只复用有效 checkpoint。"""

        node = node_context.node
        parameters = self.project_parameters_by_node.get(node.node_id, {})
        parameters_hash = typed_canonical_hash(parameters)
        store = PartitionCheckpointStore(
            node_context.external_store.root.parent,
            node_execution_id,
        )
        minute_root = getattr(environment, "minute_data_root", None)
        roots = {"runtime_artifacts": node_context.external_store.root}
        if minute_root is not None:
            roots["minute_data"] = Path(minute_root)
        minute_input = next(
            (
                item
                for item in project_inputs
                if item.artifact.artifact_type == "data.minute-bars.v1"
            ),
            None,
        )
        if minute_input is not None:
            roots["runtime_artifact"] = (
                node_context.external_store.objects_root
                / minute_input.artifact.artifact_key
            )
        outputs_by_partition: dict[str, Mapping[str, object]] = {}
        state: ProjectWorkerState | None = None
        stateful: bool | None = None
        continuous_prefix = True
        for partition in dataset.partitions:
            expectation = PartitionCheckpointExpectation(
                node_execution_id=node_execution_id,
                partition_key=partition.partition_key,
                input_partition_id=typed_canonical_hash(partition.to_dict()),
                implementation_id=node.implementation_id,
                parameters_hash=parameters_hash,
                fixed_clock=node_context.fixed_clock,
                root_seed=node_context.root_seed,
                state_in_semantic_hash=(
                    None
                    if state is None
                    else str(state.commit["semantic_hash"])
                ),
            )
            reusable = store.exists(partition.partition_key) and (
                stateful is not True or continuous_prefix
            )
            if reusable:
                checkpoint = store.load(
                    expectation,
                    external_store=node_context.external_store,
                )
                checkpoint_stateful = checkpoint.state_out is not None
                if stateful is not None and checkpoint_stateful != stateful:
                    raise RuntimeIntegrityError("项目分区 state 合同在月份间发生变化")
                stateful = checkpoint_stateful
                outputs_by_partition[partition.partition_key] = checkpoint.outputs
                state = self._project_state_from_checkpoint(
                    checkpoint,
                    node_context.external_store,
                )
                continue
            if stateful is True:
                continuous_prefix = False
            partition_attempt = self._next_partition_attempt_root(
                node_context.work_dir,
                partition.partition_key,
            )
            from research_pipeline.data_plane import PartitionedDatasetResolver

            verified_partition = PartitionedDatasetResolver(roots).resolve_partition(
                dataset,
                partition.partition_key,
            )
            from .project_causal_minute import frozen_minute_scope_input
            scope_input = frozen_minute_scope_input(environment, parameters.get("minute_scope"), dataset)
            result = execute_project_worker_attempt(
                registry=self.project_registry,
                implementation_id=node.implementation_id,
                node_id=node.node_id,
                run_id=run_id,
                attempt_id=f"{attempt_id}-{partition.partition_key}",
                attempt_root=partition_attempt,
                inputs=project_inputs,
                parameters=parameters,
                fixed_clock=node_context.fixed_clock,
                root_seed=node_context.root_seed,
                budget=node_context.remaining_resource_budget(),
                resource_check=node_context.remaining_resource_budget,
                process_slots=node_context.process_slots,
                partition_key=partition.partition_key,
                dataset_roots=roots,
                verified_partition_id=typed_canonical_hash(
                    verified_partition.reference.to_dict()
                ),
                state_in=state,
                minute_scope_input=scope_input,
            )
            current_stateful = result.state is not None
            if stateful is not None and current_stateful != stateful:
                raise RuntimeIntegrityError("项目分区 state 合同在月份间发生变化")
            stateful = current_stateful
            partition_lifecycle = (
                None if lifecycle is None else AttemptArtifactLifecycle(
                    lifecycle.root, node.node_id,
                    partition_attempt.relative_to(lifecycle.root / "work").as_posix(),
                    node_context.external_store,
                )
            )
            if state is not None and partition_lifecycle is not None:
                state_commit_previous = node_context.external_store.verify(str(state.commit["semantic_hash"]))
                partition_lifecycle.register(
                    category="worker_state_input",
                    source=partition_attempt / "inputs/runtime_state/content.bin",
                    commit=state_commit_previous,
                    files={"": next(iter(state_commit_previous.files))},
                    worker_exited=result.process_cleanup_status == "complete",
                )
            committed_outputs = {
                output.port: self._commit_project_worker_output(
                    node_context.external_store,
                    output,
                )
                for output in result.outputs
            }
            state_commit = (
                None
                if result.state is None
                else self._commit_project_worker_state(
                    node_context.external_store,
                    result.state,
                )
            )
            checkpoint = PartitionCheckpoint(
                expectation,
                committed_outputs,
                state_commit,
                (
                    None
                    if result.state is None
                    else str(result.state.commit["schema_hash"])
                ),
            )
            # 交接期间同步保留节点累计峰值；释放不能掩盖短暂副本重叠。
            from research_pipeline.platform.process_resources import (
                _project_sampling_scope,
            )
            with _project_sampling_scope(partition_attempt) as partition_sampler:
                if partition_sampler is None:
                    partition_sampler = ResourceUsageSampler(node_context.work_dir)
                partition_sampler._sample(force_scratch=True)
                if partition_sampler._started:
                    partition_sampler.wall_milliseconds = max(
                        partition_sampler.wall_milliseconds,
                        round((time.monotonic() - partition_sampler._started) * 1000),
                    )
                _require_sampled_resources(
                    partition_sampler, budget=node_context.effective_resource_budget,
                    reservation=ResourceVector.from_budget(node_context.effective_resource_budget,
                                                          process_slots=node_context.process_slots or partition_sampler.max_processes),
                )
            store.commit(checkpoint)
            if partition_lifecycle is not None:
                for output in result.outputs:
                    partition_lifecycle.register_worker(
                        output, committed_outputs[output.port],
                        worker_exited=result.process_cleanup_status == "complete",
                    )
                if result.state is not None:
                    partition_lifecycle.register(
                        category="worker_output", source=result.state.path,
                        commit=state_commit, files={"": "runtime_state/content.bin"},
                        worker_exited=result.process_cleanup_status == "complete",
                    )
            outputs_by_partition[partition.partition_key] = committed_outputs
            state = self._project_state_from_checkpoint(checkpoint, node_context.external_store)
            if partition_lifecycle is not None:
                partition_lifecycle.resources_accepted = True
                partition_lifecycle.release_partition(checkpoint_committed=True)
        return RuntimeNodeOutputs(
            self.assemble_partitioned_project_outputs(
                node_context.external_store,
                outputs_by_partition,
            )
        )

    @staticmethod
    def _partitioned_project_dataset(
        inputs: tuple[ProjectRuntimeInput, ...],
    ) -> PartitionedDatasetRef | None:
        candidates = []
        for item in inputs:
            if item.artifact.artifact_type != "data.minute-bars.v1":
                continue
            try:
                payload = json.loads(item.content.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RuntimeIntegrityError("项目分钟输入 manifest 无法解析") from exc
            raw = payload.get("partitioned_dataset") if isinstance(payload, Mapping) else None
            if not isinstance(raw, Mapping):
                raise RuntimeIntegrityError("项目分钟输入缺少分区 manifest")
            candidates.append(PartitionedDatasetRef.from_dict(raw))
        if not candidates:
            return None
        if len(candidates) != 1:
            raise RuntimeIntegrityError("项目分区执行当前要求恰好一个分钟数据输入")
        return candidates[0]

    @staticmethod
    def _next_partition_attempt_root(work_root: Path, partition_key: str) -> Path:
        base = work_root / "partitions" / partition_key
        base.mkdir(parents=True, exist_ok=True)
        number = 1
        while (base / f"attempt-{number}").exists():
            number += 1
        target = base / f"attempt-{number}"
        target.mkdir()
        return target

    @staticmethod
    def _commit_project_worker_output(external, output):
        staging = external.prepare()
        if output.path.is_dir():
            if output.commit.get("publish_at_artifact_root", False):
                shutil.copytree(output.path, staging, dirs_exist_ok=True)
            else:
                shutil.copytree(output.path, staging / output.port)
            return external.commit(
                staging,
                artifact_name=output.port,
                artifact_type=output.artifact_type,
                producer_scope="project",
            )
        with output.path.open("rb") as handle:
            header = handle.read(4)
            handle.seek(max(0, output.path.stat().st_size - 4))
            footer = handle.read(4)
        suffix = (
            "data.parquet"
            if header == footer == b"PAR1"
            else "content.bin"
        )
        target = staging / output.port / suffix
        target.parent.mkdir()
        shutil.copyfile(output.path, target)
        return external.commit(
            staging,
            artifact_name=output.port,
            artifact_type=output.artifact_type,
            producer_scope="project",
        )

    @staticmethod
    def _commit_project_worker_state(external, state: ProjectWorkerState):
        staging = external.prepare()
        target = staging / "runtime_state" / "content.bin"
        target.parent.mkdir()
        shutil.copyfile(state.path, target)
        return external.commit(
            staging,
            artifact_name="runtime_state",
            artifact_type="runtime.project-state",
            producer_scope="project",
        )

    @staticmethod
    def _project_state_from_checkpoint(
        checkpoint: PartitionCheckpoint,
        external: ExternalArtifactStore,
    ) -> ProjectWorkerState | None:
        if checkpoint.state_out is None:
            return None
        commit = checkpoint.state_out
        if len(commit.files) != 1 or checkpoint.state_out_schema_hash is None:
            raise RuntimeIntegrityError("项目分区 state checkpoint 文件合同无效")
        relative_path = next(iter(commit.files))
        path = external.objects_root / commit.semantic_hash / relative_path
        return ProjectWorkerState(
            path,
            {
                "schema_hash": checkpoint.state_out_schema_hash,
                "semantic_hash": commit.semantic_hash,
                "content_hash": commit.files[relative_path],
                "byte_size": path.stat().st_size,
            },
        )

    @staticmethod
    def assemble_partitioned_project_outputs(external, by_partition):
        if not by_partition:
            raise RuntimeIntegrityError("项目分区执行没有输出")
        ports = set(next(iter(by_partition.values())))
        if any(set(outputs) != ports for outputs in by_partition.values()):
            raise RuntimeIntegrityError("项目分区输出端口在月份间不一致")
        values = {}
        for port in sorted(ports):
            staging = external.prepare()
            artifact_type = None
            manifest = []
            for partition_key, outputs in sorted(by_partition.items()):
                commit = outputs[port]
                if artifact_type is None:
                    artifact_type = commit.artifact_type
                elif artifact_type != commit.artifact_type:
                    raise RuntimeIntegrityError("项目分区输出类型在月份间不一致")
                source_root = external.objects_root / commit.semantic_hash
                data_files = [
                    path for path in commit.files if path.endswith((".parquet", ".bin"))
                ]
                if len(data_files) != 1:
                    raise RuntimeIntegrityError("项目分区输出必须恰好包含一个数据文件")
                source_relative = data_files[0]
                suffix = Path(source_relative).name
                target = staging / port / partition_key / suffix
                target.parent.mkdir(parents=True)
                shutil.copyfile(source_root / source_relative, target)
                manifest.append({
                    "partition_key": partition_key,
                    "artifact_key": commit.semantic_hash,
                    "source_file": source_relative,
                })
            (staging / "partition_manifest.json").write_text(
                canonical_json({"partitions": manifest}),
                encoding="utf-8",
            )
            committed = external.commit(
                staging,
                artifact_name=port,
                artifact_type=str(artifact_type),
                producer_scope="project",
            )
            values[port] = RuntimeNodeValue.external(committed)
        return values

    @staticmethod
    def _project_input(
        port: str,
        value: RuntimeNodeValue,
        external: ExternalArtifactStore,
        *,
        admitted_plans: Mapping[str, object] | None = None,
        declared_request_ids: frozenset[str] = frozenset(),
        fixed_clock: str | None = None,
    ) -> ProjectRuntimeInput:
        if value.inline_content is not None:
            artifact = ArtifactRef(
                port,
                value.artifact_ref.artifact_type,
                value.artifact_ref.artifact_key,
                value.artifact_ref.content_hash,
            )
            return ProjectRuntimeInput.from_verified(
                artifact,
                value.inline_content,
                typed_canonical_hash({"artifact_type": artifact.artifact_type}),
            )
        commit = value.external_commit
        if commit is None or external.verify(commit.semantic_hash) != commit:
            raise RuntimeIntegrityError("项目算子 external 输入引用漂移")
        if commit.artifact_type in {"data.minute-bars.1m.v1", "data.minute-bars.v1"}:
            relative_path = "result.json"
            content_hash = commit.files.get(relative_path)
            if content_hash is None:
                raise RuntimeIntegrityError("项目分钟输入缺少 result.json")
            content = (
                external.objects_root / commit.semantic_hash / relative_path
            ).read_bytes()
            schema_hash = typed_canonical_hash({"artifact_type": commit.artifact_type})
            artifact = ArtifactRef(
                port,
                commit.artifact_type,
                commit.semantic_hash,
                content_hash,
            )
            if commit.artifact_type == "data.minute-bars.v1":
                return ProjectRuntimeInput.from_verified(artifact, content, schema_hash)
            request_admissions = ProjectNodeRunner._minute_request_admissions(
                content,
                artifact=artifact,
                schema_hash=schema_hash,
                admitted_plans=admitted_plans,
                declared_request_ids=declared_request_ids,
                fixed_clock=fixed_clock,
            )
            if request_admissions:
                return ProjectRuntimeInput.from_verified(
                    artifact,
                    content,
                    schema_hash,
                    request_admissions=request_admissions,
                )
        if commit.artifact_type == "data.columnar-bundle.v1":
            source_root = external.objects_root / commit.semantic_hash
            request_tables = ProjectNodeRunner._request_tables_from_data_bundle(
                source_root
            )
            if admitted_plans is not None:
                if fixed_clock is None:
                    raise RuntimeIntegrityError("项目 request admission 缺少固定时钟")
                for request_id, descriptor in request_tables.items():
                    plan = admitted_plans.get(request_id)
                    if plan is None or plan.plan_hash != descriptor["admitted_plan_hash"]:
                        raise RuntimeIntegrityError(
                            f"项目 request 与正式准入计划不一致: {request_id}"
                        )
                    descriptor["admission"] = ProjectNodeRunner._project_request_admission(
                        plan,
                        descriptor,
                        fixed_clock=fixed_clock,
                    )
            artifact = ArtifactRef(
                port,
                commit.artifact_type,
                commit.semantic_hash,
                commit.artifact_ref.content_hash,
            )
            return ProjectRuntimeInput.from_verified(
                artifact,
                b"",
                typed_canonical_hash({
                    request_id: {
                        "source_identity": item["source_identity"],
                        "schema_hash": item["schema_hash"],
                    }
                    for request_id, item in sorted(request_tables.items())
                }),
                source_root=source_root,
                request_tables=request_tables,
            )
        schema_hash = typed_canonical_hash(dict(commit.schema_hashes))
        artifact = ArtifactRef(
            port,
            commit.artifact_type,
            commit.semantic_hash,
            commit.artifact_ref.content_hash,
        )
        return ProjectRuntimeInput.from_verified(
            artifact,
            b"",
            schema_hash,
            source_root=external.objects_root / commit.semantic_hash,
            files=commit.files,
        )

    @staticmethod
    def _minute_request_admissions(
        content: bytes,
        *,
        artifact: ArtifactRef,
        schema_hash: str,
        admitted_plans: Mapping[str, object] | None,
        declared_request_ids: frozenset[str],
        fixed_clock: str | None,
    ) -> dict[str, Mapping[str, object]]:
        """从已验证分钟工件投影显式绑定 request 的只读准入事实。"""

        if not declared_request_ids:
            return {}
        try:
            payload = json.loads(content.decode("utf-8"))
            request_id = payload.get("request_id")
            raw_dataset = payload.get("partitioned_dataset")
            if not isinstance(request_id, str) or not request_id:
                raise ValueError
            if request_id not in declared_request_ids:
                return {}
            if not isinstance(raw_dataset, Mapping):
                raise ValueError
            dataset = PartitionedDatasetRef.from_dict(raw_dataset)
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise RuntimeIntegrityError("项目分钟输入缺少有效 request lineage") from exc
        lineage = dataset.lineage
        plan_hash = lineage.get("admitted_plan_hash")
        source_revision_hash = lineage.get("source_revision_hash")
        if admitted_plans is None:
            raise RuntimeIntegrityError("项目分钟 admission 缺少正式准入计划")
        if fixed_clock is None:
            raise RuntimeIntegrityError("项目分钟 admission 缺少固定时钟")
        plan = admitted_plans.get(request_id)
        if (
            plan is None
            or plan.plan_hash != plan_hash
            or not isinstance(source_revision_hash, str)
            or len(source_revision_hash) != 64
        ):
            raise RuntimeIntegrityError(
                f"项目分钟 request 与正式准入计划不一致: {request_id}"
            )
        source_snapshot_hash = payload.get("source_snapshot_hash")
        if (
            not isinstance(source_snapshot_hash, str)
            or len(source_snapshot_hash) != 64
            or any(char not in "0123456789abcdef" for char in source_snapshot_hash)
        ):
            raise RuntimeIntegrityError("项目分钟输入缺少有效 source snapshot")
        descriptor = {
            "source_identity": artifact.artifact_key,
            "schema_hash": schema_hash,
            "source_revision_hash": source_revision_hash,
            "physical_snapshot_id": source_snapshot_hash,
        }
        descriptor["admission"] = ProjectNodeRunner._project_request_admission(
            plan,
            descriptor,
            fixed_clock=fixed_clock,
        )
        return {request_id: descriptor}

    @staticmethod
    def _request_tables_from_data_bundle(
        source_root: Path,
    ) -> dict[str, Mapping[str, object]]:
        """从已验证外部工件建立 request 到冻结 Parquet 文件的索引。"""

        from research_pipeline.data_plane.research_data_bundle import (
            validate_research_data_bundle,
        )

        try:
            payload = json.loads((source_root / "result.json").read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeIntegrityError("项目数据 bundle 缺少有效 result.json") from exc
        raw_bundle = payload.get("data_bundle") if isinstance(payload, Mapping) else None
        if not isinstance(raw_bundle, Mapping):
            raise RuntimeIntegrityError("项目数据 bundle 缺少 request 引用")
        try:
            bundle = validate_research_data_bundle(raw_bundle)
        except ValueError as exc:
            raise RuntimeIntegrityError("项目数据 bundle 合同或身份无效") from exc
        references = bundle["references"]
        admitted_plan_hashes = bundle["admitted_plan_hashes"]
        if not references:
            raise RuntimeIntegrityError("项目数据 bundle 缺少 request 引用")
        resolver = ArtifactResolver(source_root / "data")
        result: dict[str, Mapping[str, object]] = {}
        for request_id, raw_reference in sorted(references.items()):
            if not isinstance(request_id, str) or not isinstance(raw_reference, Mapping):
                raise RuntimeIntegrityError("项目数据 bundle 的 request 引用无效")
            try:
                reference = DatasetArtifactRef.from_dict(raw_reference)
                resolver.resolve(reference)
            except Exception as exc:
                raise RuntimeIntegrityError(
                    f"项目数据 bundle 的 request={request_id} 工件无效"
                ) from exc
            if reference.contract_version == "direct-dataset-ref-v1":
                result[request_id] = {
                    "admitted_plan_hash": str(admitted_plan_hashes[request_id]),
                    "source_identity": reference.source_identity,
                    "schema_hash": reference.schema_hash,
                    "source_revision_hash": reference.source_revision_hash,
                    "source_kind": "direct",
                    "direct_reference": reference.to_dict(),
                    "direct_root": str(source_root / "data"),
                }
                continue
            files = tuple(
                {
                    "relative_path": (
                        Path("data") / reference.relative_path / relative_path
                    ).as_posix(),
                    "byte_size": (
                        source_root / "data" / reference.relative_path / relative_path
                    ).stat().st_size,
                }
                for relative_path in reference.partitions
            )
            result[request_id] = {
                "admitted_plan_hash": str(admitted_plan_hashes[request_id]),
                "source_identity": reference.manifest_hash,
                "schema_hash": reference.schema_hash,
                "source_revision_hash": reference.source_revision_hash,
                "physical_snapshot_id": reference.physical_snapshot_id,
                "files": files,
            }
        return result

    @staticmethod
    def _project_request_admission(
        plan,
        descriptor,
        *,
        fixed_clock: str,
    ) -> dict[str, object]:
        """将真实计划与已验证工件投影为项目只读事实。"""
        query = plan.query
        try:
            reference_clock = datetime.fromisoformat(fixed_clock)
            as_of_cutoff = resolve_as_of_cutoff(
                query.as_of,
                reference_clock=reference_clock,
                field="QueryIR as_of",
            )
        except (QueryIRInvalidError, ValueError) as exc:
            raise RuntimeIntegrityError("项目 request as_of 无法按固定时钟解释") from exc
        return {
            "plan_hash": plan.plan_hash,
            "dataset_id": query.dataset_id,
            "dataset_version": query.dataset_version,
            "field_ids": list(query.field_ids),
            "time_range": {
                "start": query.time_range.start.isoformat(),
                "end": query.time_range.end.isoformat(),
            },
            "universe": {
                "instruments": list(query.universe.instruments),
                "snapshot_id": query.universe.snapshot_id,
            },
            "as_of": str(query.as_of),
            "as_of_cutoff": as_of_cutoff.isoformat(),
            "object_name": plan.object_name,
            "source_profile": plan.source_profile,
            "input_claim_ceiling": plan.input_claim_ceiling,
            "availability_policy_hash": plan.availability_policy_hash,
            "daily_availability_policy_ref": plan.daily_availability_policy_ref,
            "daily_availability_rule": plan.daily_availability_rule,
            "publication_id": (
                None if plan.factor_publication is None
                else plan.factor_publication.publication_id
            ),
            "source_revision_hash": descriptor["source_revision_hash"],
            **({"source_identity": descriptor["source_identity"]} if descriptor.get("source_kind") == "direct"
               else {"physical_snapshot_id": descriptor["physical_snapshot_id"]}),
        }

    @staticmethod
    def _verify_project_request_consumption(inputs, traces, parameters) -> None:
        bound = {
            item.artifact.name: item
            for item in inputs
            if (
                getattr(item, "request_tables", {})
                or getattr(item, "request_admissions", {})
            )
        }
        if not bound:
            return
        if not isinstance(traces, Mapping) or set(traces) != set(bound):
            raise RuntimeIntegrityError("项目 request 消费轨迹缺失")
        declared = _declared_request_ids(parameters)
        for port, item in bound.items():
            request_tables = getattr(item, "request_tables", {})
            request_admissions = getattr(item, "request_admissions", {})
            requests = request_tables or request_admissions
            selected = {
                key: value
                for key, value in requests.items()
                if key in declared
            }
            trace = traces[port]
            if not isinstance(trace, Mapping) or set(trace) != set(selected):
                raise RuntimeIntegrityError("项目 request 消费集合不闭合")
            for request_id, descriptor in selected.items():
                row = trace[request_id]
                if (
                    not isinstance(row, Mapping)
                    or row.get("source_identity") != descriptor["source_identity"]
                    or row.get("schema_hash") != descriptor["schema_hash"]
                ):
                    raise RuntimeIntegrityError("项目 request 消费身份或字段漂移")
                if row.get("metadata_only") is True:
                    if set(row) != {
                        "source_identity", "schema_hash", "metadata_only",
                    }:
                        raise RuntimeIntegrityError("项目 request 元数据消费轨迹无效")
                    continue
                if request_admissions:
                    raise RuntimeIntegrityError("项目 admission 输入不得报告数据行消费")
                if (
                    set(row) != {
                        "source_identity", "schema_hash", "columns", "row_count",
                    }
                    or not isinstance(row.get("columns"), list)
                    or not set(row["columns"]) <= set(
                        descriptor["admission"]["field_ids"]
                    )
                ):
                    raise RuntimeIntegrityError("项目 request 消费身份或字段漂移")
                if descriptor.get("source_kind") == "direct":
                    # 核心读取器仅在流完整结束后交付轨迹；直接来源没有物化行数。
                    if type(row.get("row_count")) is not int or row["row_count"] < 0:
                        raise RuntimeIntegrityError("项目直接request消费行数无效")
                    continue
                import pyarrow.parquet as pq

                expected_rows = sum(
                    pq.read_metadata(item.source_root / file["relative_path"]).num_rows
                    for file in descriptor["files"]
                )
                if row.get("row_count") != expected_rows:
                    raise RuntimeIntegrityError("项目 request 未完整消费已验证行")
