"""已准入计划到数据平面、统一 Runtime 与自包含 Result 的完整命令。"""

from __future__ import annotations


from research_pipeline.platform.stage_timing import timed
from research_pipeline.platform.directory_watch import project_bundle_check_scope

from argparse import Namespace
from dataclasses import replace
import json
import hashlib
from pathlib import Path
from time import perf_counter
from typing import TYPE_CHECKING, Callable, Mapping

from research_pipeline.data_plane import PathRolePolicy
from research_pipeline.data_plane.research_data_bundle import (
    merge_research_data_bundles,
)
from research_pipeline.extensions import (
    AdmittedProjectOperatorRegistry,
)
from research_pipeline.platform import installed_distribution_digest, typed_canonical_hash
from research_pipeline.platform.metric_contracts import (
    MetricDefinition, MetricReachabilityProof,
)
from research_pipeline.platform.validation import write_canonical_json_atomic
from research_pipeline.research.semantics import ResearchSemantics
from research_pipeline.results import ResultAssembler, ResultSpec
from research_pipeline.runtime import (
    AuditEnvironmentManifest,
    ArtifactRef,
    ExecutionMode,
    ExternalArtifactStore,
    ResourceCapacity,
    RuntimeExecutionService,
    ResourceVector,
)
from research_pipeline.runtime.liveness import RuntimeLiveness
from research_pipeline.runtime.state import RuntimeProjection
from research_pipeline.runtime.scheduler import (
    DEFAULT_RUNTIME_LOCAL_PROCESS_SLOTS,
    DEFAULT_RUNTIME_MEMORY_BYTES,
    DEFAULT_RUNTIME_SCRATCH_BYTES,
    DEFAULT_RUNTIME_CPU_SLOTS,
)
from research_pipeline.runtime.diagnostics import (
    read_finalize_status,
    safe_error_summary,
    write_finalize_status,
)
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest
from research_pipeline.runtime.adapters.common import ResearchRunEnvironment
from research_pipeline.runtime.dag_parallel import spawn_base_process_slots, supervisor_process_slots
from research_pipeline.runtime.operator_registry import (
    admitted_implementation_manifest_hash,
    operator_process_slots_by_node,
)
if TYPE_CHECKING:
    from research_pipeline.runtime.resource_pool import ResourceGovernor

from research_pipeline.runtime.failed_run_reuse import prepare_failed_run_reuse
from research_pipeline.runtime.required_run_reuse import prepare_required_run_reuse

from .research_plan_store import (
    load_operator_graph_research_plan, read_prepared_research_plan,
)
from .command_suggestion import command_suggestion
from .runtime_options import RuntimeOptions


@timed("other")
def _execute(args, *, prepared_plan=None, runtime_options: RuntimeOptions | None = None) -> dict[str, object]:
    if runtime_options is None:
        return _execute_operator_graph(args, prepared_plan=prepared_plan)
    return _execute_operator_graph(args, prepared_plan=prepared_plan, runtime_options=runtime_options)


@project_bundle_check_scope()
def _execute_operator_graph(
    args, *, prepared_plan=None, runtime_options: RuntimeOptions | None = None,
) -> dict[str, object]:
    from research_pipeline.platform.audit_mode import strict_audit_scope
    from research_pipeline.platform.lean_runtime import lean_runtime_check_scope
    options = RuntimeOptions.from_namespace(args) if runtime_options is None else runtime_options
    _require_formal_execution_arguments(options)
    if getattr(args, "acceptance_proof", None) is not None:
        raise ValueError("acceptance-proof 已删除；研究复现请使用项目算法测试")
    typed_arguments = {} if runtime_options is None else {"runtime_options": options}
    _validate_run_paths(args, **typed_arguments)
    _validate_input_storage_reuse(options)
    restore = getattr(args, "runtime_resume", False) and not getattr(args, "runtime_rerun_parent_root", None)
    original_audit = getattr(args, "strict_audit", False)
    owner = RuntimeLiveness(args.run_root, run_id=None, phase="starting").start()
    try:
        with strict_audit_scope(original_audit, frozen_cache_audit=original_audit if restore else None), lean_runtime_check_scope():
            return _execute_owned_operator_graph(args, owner, prepared_plan=prepared_plan, **typed_arguments)
    finally:
        owner.stop()


def _execute_owned_operator_graph(
    args, owner: RuntimeLiveness, *, prepared_plan=None, runtime_options: RuntimeOptions | None = None,
) -> dict[str, object]:
    started = perf_counter()
    options = RuntimeOptions.from_namespace(args) if runtime_options is None else runtime_options
    if getattr(args, "execution_engine", "unified") != "unified":
        raise ValueError("execution_engine 迁移参数已删除；正式运行只使用统一 Runtime")
    if runtime_options is None:
        _require_data_run_arguments(args)
    else:
        _require_data_run_arguments(args, runtime_options=options)
    from_disk = prepared_plan is None
    if from_disk:
        prepared_plan = read_prepared_research_plan(target=args.plan)
    elif prepared_plan.directory != Path(args.plan).resolve() or getattr(args, "runtime_resume", False):
        raise ValueError("同次准入对象只能用于其原计划的新运行")
    manifest, admitted, dag, recipe, registry = (
        prepared_plan.manifest, prepared_plan.admitted, prepared_plan.dag,
        prepared_plan.recipe, prepared_plan.registry,
    )
    minute_scope_inputs = prepared_plan.minute_scope_inputs
    minute_scan_plans = prepared_plan.minute_scan_plans
    plan_ready = perf_counter()
    if args.root_seed != manifest["root_seed"] or args.clock != manifest["fixed_clock"]:
        raise ValueError("run 的 clock/root_seed 必须与算子图计划完全一致")
    if minute_scan_plans:
        minute_root = options.minute_data_root
        if minute_root is None or Path(minute_root).resolve() != Path(manifest["minute_data_root"]).resolve():
            raise ValueError("运行 minute-data-root 必须与准入来源一致")
        if from_disk:
            from research_pipeline.data_plane.minute_scan import verify_minute_scan_source
            for scan_plan in minute_scan_plans.values():
                verify_minute_scan_source(scan_plan, allowed_root=minute_root)
    _validate_frozen_input_source(options, manifest)
    from .daily_schedule import verify_schedule_sources
    verify_schedule_sources(recipe, args)
    implementation_manifest_hash = admitted_implementation_manifest_hash(registry)
    resource_capacity = _runtime_resource_capacity(options)
    workers = _resolve_worker_count(
        requested=options.workers,
        mode=options.mode,
        dag=dag,
        capacity=resource_capacity,
        registry=registry,
    )
    options = replace(options, workers=workers)
    args.workers = workers
    declared_process_slots = operator_process_slots_by_node(
        dag,
        recipe,
        registry,
    )
    required_process_slots = max(declared_process_slots.values())
    if options.mode != ExecutionMode.DETERMINISTIC_SERIAL.value:
        required_process_slots = max(required_process_slots, spawn_base_process_slots()) + supervisor_process_slots()
    _validate_resource_governance_arguments(options, required_process_slots=required_process_slots)
    database = None if not args.data_db else Path(args.data_db).resolve()
    if database is not None and not database.is_file():
        raise ValueError("显式只读 data-db 不存在")
    source_databases = _source_database_arguments(options)
    database_probe = None if database is None else (database.stat().st_size, database.stat().st_mtime_ns)
    source_database_probes = {
        profile: (path.stat().st_size, path.stat().st_mtime_ns)
        for profile, path in sorted(source_databases.items())
    }
    run_root = Path(args.run_root).resolve()
    run_root.mkdir(parents=True, exist_ok=True)
    if getattr(args, "runtime_resume", False):
        _require_original_research_identity(run_root, manifest)
    _write_json_atomic(
        run_root / "research.identity.json",
        _mapping(manifest["research_identity"], "research_identity"),
    )
    _write_json_atomic(
        run_root / "research.metric-contract.json",
        _mapping(manifest["metric_contract"], "metric_contract"),
    )
    _write_json_atomic(
        run_root / "research.claim-contract.json",
        _mapping(manifest["claim_contract"], "claim_contract"),
    )
    if isinstance(manifest.get("research_semantics"), Mapping):
        _write_json_atomic(
            run_root / "research.semantics.json",
            {
                **dict(manifest["research_semantics"]),
                "effective_claim_level": manifest["effective_claim_level"],
            },
        )
    inputs_ready = perf_counter()
    runtime_projections: list[RuntimeProjection] = []
    runtime_result = _execute_unified_operator_runtime(
        args=args,
        options=options,
        result_spec=prepared_plan.result_spec,
        minute_scope_inputs=minute_scope_inputs,
        minute_scan_plans=minute_scan_plans,
        manifest=manifest,
        admitted=admitted,
        dag=dag,
        recipe=recipe,
        registry=registry,
        database=database,
        source_databases=source_databases,
        minute_data_root=Path(options.minute_data_root).resolve() if options.minute_data_root else None,
        resource_capacity=resource_capacity,
        owner=owner,
        projection_sink=runtime_projections.append,
    )
    runtime_finished = perf_counter()
    result_payload = _finalize_operator_graph_result(
        args=args,
        manifest=manifest,
        admitted=admitted,
        result_spec=prepared_plan.result_spec,
        metric_proofs=prepared_plan.metric_proofs,
        runtime_result=runtime_result,
        runtime_projection=runtime_projections[0] if runtime_projections else None,
        implementation_manifest_hash=implementation_manifest_hash,
        database=database,
        database_probe=database_probe,
        source_databases=source_databases,
        source_database_probes=source_database_probes,
        owner=owner,
    )
    _write_json_atomic(run_root / "run-timing.json", {
        "plan_load_seconds": plan_ready - started, "input_setup_seconds": inputs_ready - plan_ready,
        "dag_seconds": runtime_finished - inputs_ready, "publish_seconds": perf_counter() - runtime_finished,
    })
    completion = {
        **result_payload,
        "next_action": "运行 report 读取 Result；也可使用 compare、export-result 或 Dashboard 消费结果。",
        **command_suggestion(
            "python", "-m", "research_pipeline", "report",
            "--result", result_payload["result_directory"],
            "--result-store", args.result_store,
            "--output", str(Path(args.run_root).resolve() / "report.md"),
            "--json",
        ),
    }
    return completion


@timed("publish")
def _finalize_operator_graph_result(
    *,
    args,
    manifest: Mapping[str, object],
    admitted: Mapping[str, object],
    runtime_result: Mapping[str, object],
    runtime_projection: RuntimeProjection | None = None,
    result_spec=None, metric_proofs=None,
    implementation_manifest_hash: str,
    database: Path | None,
    database_probe: tuple[int, int] | None,
    source_databases: Mapping[str, Path],
    source_database_probes: Mapping[str, tuple[int, int]],
    owner: RuntimeLiveness | None = None,
) -> dict[str, object]:
    """投影 Runtime 之后的唯一 Result finalize 生命周期。"""

    finalize_status = read_finalize_status(args.run_root)
    if (getattr(args, "runtime_resume", False)
            and finalize_status["status"] == "failed"
            and finalize_status["result_published"] is False):
        write_finalize_status(args.run_root, status="pending", retry_failed=True)
    else:
        write_finalize_status(args.run_root, status="pending")
    liveness = owner
    result_bundle = None
    result_directory = None

    def capture_published_result(bundle, directory: Path) -> None:
        nonlocal result_bundle, result_directory
        result_bundle = bundle
        result_directory = directory

    try:
        if liveness is None:
            liveness = RuntimeLiveness(
                args.run_root, run_id=str(runtime_result["run_id"]), phase="finalizing",
            ).start()
        else:
            liveness.update("finalizing")
        completion_metadata = runtime_result.get("completion_metadata")
        if not isinstance(completion_metadata, Mapping):
            raise ValueError("统一 Runtime 缺少 completion metadata")
        if database is not None and (database.stat().st_size, database.stat().st_mtime_ns) != database_probe:
            raise ValueError("算子图正式运行后数据库指纹发生变化")
        if {
            profile: (path.stat().st_size, path.stat().st_mtime_ns)
            for profile, path in sorted(source_databases.items())
        } != source_database_probes:
            raise ValueError("算子图正式运行后额外只读数据库指纹发生变化")
        data_bundle = _runtime_data_bundle(runtime_result, args.run_root)
        references = data_bundle.get("references")
        if not isinstance(references, Mapping):
            raise ValueError("正式 Result 缺少 data bundle references")
        claim_contract = manifest.get("claim_contract")
        if not isinstance(claim_contract, Mapping):
            raise ValueError("正式 Result 缺少 claim contract")
        if result_spec is None:
            result_spec = ResultSpec.from_dict(manifest["result_spec"])
        if metric_proofs is None:
            metric_proofs = tuple(MetricReachabilityProof.from_dict(item) for item in manifest["metric_proofs"])
        effective_claim_level = str(
            manifest.get("effective_claim_level", claim_contract["max_claim_level"])
        )
        result_bundle, result_directory, _ = ResultAssembler(
            args.result_store
        ).finalize(
            run_root=args.run_root,
            project_id=str(manifest["package_id"]),
            package_hash=str(manifest["package_hash"]),
            plan_hash=str(manifest["package_plan_hash"]),
            result_spec=result_spec,
            catalog_hashes={
                request_id: plan.catalog_hash
                for request_id, plan in sorted(admitted.items())
            },
            data_references=references,
            metric_proofs=metric_proofs,
            implementation_manifest_hash=implementation_manifest_hash,
            claim_level=effective_claim_level,
            formal_input_request_ids=tuple(manifest["consumed_request_ids"]),
            input_claim_ceilings=manifest["input_claim_ceilings"],
            metric_definitions=tuple(
                MetricDefinition.from_dict(item)
                for item in manifest.get("metric_definitions", ())
            ),
            research_cost_assumption=manifest.get("research_cost_assumption"),
            published_hook=capture_published_result,
            runtime_record=runtime_result if runtime_projection is not None else None,
            runtime_projection=runtime_projection,
        )
        result_payload = {
            "contract_version": "research-run-completion-v1",
            "status": "result_finalized",
            "scope": "local_only",
            "package_id": manifest["package_id"],
            "package_plan_hash": manifest["package_plan_hash"],
            "dag_hash": manifest["dag_hash"],
            **({"database_unchanged": True} if database is not None else {
                "input_source": "archived_snapshot", "database_opened": False,
            }),
            "execution_engine": "unified",
            "runtime_run_id": runtime_result["run_id"],
            "result_id": result_bundle.result_id,
            "result_directory": str(result_directory),
            "completion_metadata": dict(completion_metadata),
        }
        write_finalize_status(
            args.run_root,
            status="succeeded",
            result_id=result_bundle.result_id,
            result_directory=str(result_directory),
            result_published=True,
        )
    except BaseException as exc:
        try:
            write_finalize_status(
                args.run_root,
                status="failed",
                result_id=(
                    None if result_bundle is None else result_bundle.result_id
                ),
                result_directory=(
                    None if result_directory is None else str(result_directory)
                ),
                result_published=result_bundle is not None,
                error=safe_error_summary(
                    exc,
                    default_error_code="result_finalize_failed",
                ),
            )
        except Exception:
            # 状态投影写入失败不能掩盖真实 finalize 异常。
            pass
        raise
    finally:
        if owner is None and liveness is not None:
            liveness.stop()
    return result_payload


def _execute_unified_operator_runtime(
    *,
    args,
    manifest,
    admitted,
    dag,
    recipe,
    registry,
    database,
    source_databases,
    minute_data_root,
    resource_capacity,
    owner: RuntimeLiveness | None = None,
    result_spec=None, minute_scope_inputs=None,
    minute_scan_plans=None,
    projection_sink: Callable[[RuntimeProjection], None] | None = None,
    options: RuntimeOptions | None = None,
):
    """把现行算子实现交给唯一统一 Runtime。"""
    options = options if options is not None else RuntimeOptions.from_namespace(args)
    runtime_root = Path(args.run_root).resolve()
    _write_or_verify_runtime_invocation(runtime_root, args, options=options)
    node_parameters = {
        node.node_id: node.to_dict()["parameters"] for node in recipe.nodes
    }
    raw_semantics = manifest.get("research_semantics")
    semantics = (
        ResearchSemantics.from_dict(raw_semantics)
        if isinstance(raw_semantics, Mapping)
        else None
    )
    strategy_spec_hashes = {
        item.strategy_id: item.spec_hash for item in registry.strategy_specs
    }
    if len(strategy_spec_hashes) != len(registry.strategy_specs):
        raise ValueError("统一 Runtime StrategySpec ID 重复")
    from .published_adjustment_snapshot import load_published_adjustment_snapshot
    environment = ResearchRunEnvironment(
        load_published_snapshot=load_published_adjustment_snapshot,
        plan_root=Path(args.plan).resolve(),
        manifest={**manifest, "persist_inputs": bool(options.persist_inputs)},
        admitted_plans=admitted,
        database=database,
        source_databases=source_databases,
        minute_data_root=minute_data_root,
        holdout_ledger_anchor=_holdout_ledger_anchor(args),
        node_parameters=node_parameters,
        semantics=semantics,
        fixed_clock=args.clock,
        root_seed=args.root_seed,
        workers=options.workers,
        resource_timeout_seconds=options.resource_timeout_seconds,
        strategy_spec_hashes=strategy_spec_hashes,
        minute_scope_inputs=minute_scope_inputs or {},
        minute_scan_plans=minute_scan_plans or {},
        research_cost_assumption=manifest.get("research_cost_assumption"),
    )

    resource_governor = _build_resource_governor(options, resource_capacity)
    audit, dependencies = _build_runtime_audit_environment(
        recipe, strict=getattr(args, "strict_audit", False), shared_resources=resource_governor is not None,
    )
    service = RuntimeExecutionService(
        no_node_timeout=options.no_node_timeout,
        no_temp_limit=options.no_temp_limit,
        audit_environment=audit,
        numerical_backend_names=tuple(sorted(dependencies)),
        resource_capacity=resource_capacity,
        resource_governor=resource_governor,
        local_process_slots=_local_process_slots(options),
        resource_timeout_seconds=options.resource_timeout_seconds,
        project_registry=(
            registry if isinstance(registry, AdmittedProjectOperatorRegistry) else None
        ),
        project_parameters_by_node=node_parameters,
        result_table_requirements_by_node=_result_table_requirements_by_node(
            result_spec if result_spec is not None else ResultSpec.from_dict(manifest["result_spec"])
        ),
    )
    process_slots_by_node = operator_process_slots_by_node(
        dag,
        recipe,
        registry,
    )
    runtime_kwargs = {
        "owner": owner,
        "projection_sink": projection_sink,
        "dag": dag,
        "environment": environment,
        "run_root": args.run_root,
        "project_id": str(manifest["package_id"]),
        "root_seed": args.root_seed,
        "fixed_clock": args.clock,
        "mode": ExecutionMode(options.mode),
        "workers": options.workers,
        "process_slots_by_node": process_slots_by_node,
        "reuse_run_roots": options.reuse_run_root,
        "node_identity_projection": str(manifest["node_identity_projection"]),
    }
    recovery = None
    parent_run_root = getattr(args, "runtime_rerun_parent_root", None)
    failed_reuse_root = options.reuse_failed_run_root
    required_reused_nodes = options.require_reused_node
    if required_reused_nodes and not failed_reuse_root:
        prepare_required_run_reuse(
            service=service,
            dag=dag,
            source_run_roots=options.reuse_run_root,
            target_run_root=runtime_root,
            root_seed=args.root_seed,
            fixed_clock=args.clock,
            required_node_ids=required_reused_nodes,
            node_identity_projection=str(manifest["node_identity_projection"]),
        )
    if failed_reuse_root:
        recovery = prepare_failed_run_reuse(
            service=service,
            dag=dag,
            source_run_root=failed_reuse_root,
            target_run_root=runtime_root,
            project_id=str(manifest["package_id"]),
            root_seed=args.root_seed,
            fixed_clock=args.clock,
            mode=ExecutionMode(options.mode),
            required_node_ids=required_reused_nodes,
            node_identity_projection=str(manifest["node_identity_projection"]),
        )
    elif parent_run_root:
        recovery_path = runtime_root / "recovery-plan.json"
        if recovery_path.is_file():
            recovery = json.loads(recovery_path.read_text(encoding="utf-8"))
        else:
            recovery = service.prepare_rerun_from(
                dag=dag,
                parent_run_root=parent_run_root,
                child_run_root=runtime_root,
                project_id=str(manifest["package_id"]),
                root_seed=args.root_seed,
                fixed_clock=args.clock,
                mode=ExecutionMode(options.mode),
                node_id=str(args.runtime_rerun_node),
            )
    if recovery is not None:
        runtime_kwargs.update({
            "parent_run_id": recovery["parent_run_id"],
            "rerun_from_node": recovery["rerun_from_node"],
            "recovery_plan_hash": recovery["recovery_plan_hash"],
        })
    retry_node_id = getattr(args, "runtime_retry_node", None)
    if retry_node_id:
        return service.retry_node(**runtime_kwargs, node_id=retry_node_id)
    return service.execute(
        **runtime_kwargs,
        resume=bool(getattr(args, "runtime_resume", False)),
    )


def _result_table_requirements_by_node(
    result_spec: ResultSpec,
) -> dict[str, tuple[dict[str, str], ...]]:
    """把已编译 ResultSpec 投影为节点提交后的即时结构校验。"""

    grouped: dict[str, list[dict[str, str]]] = {}
    for table in result_spec.tables:
        grouped.setdefault(table.source_node_id, []).append(
            {
                "table_id": table.table_id,
                "source_port": table.source_port,
                "artifact_type": table.artifact_type,
                "path_prefix": table.path_prefix,
            }
        )
    return {
        node_id: tuple(sorted(items, key=lambda item: item["table_id"]))
        for node_id, items in sorted(grouped.items())
    }


def _build_runtime_audit_environment(recipe, *, strict=False, shared_resources=False) -> tuple[AuditEnvironmentManifest, dict[str, str]]:
    from importlib.metadata import version
    from research_pipeline.platform.audit_mode import strict_audit_enabled
    strict = strict or strict_audit_enabled() or any("holdout" in node.operator_id for node in recipe.nodes)
    dependencies = {}
    for name in ("numpy", "pandas", "pyarrow", "duckdb"):
        if strict:
            distribution_name, _, digest = installed_distribution_digest(name)
            dependencies[distribution_name.lower()] = digest
        else:
            dependencies[name] = typed_canonical_hash({"name": name, "version": version(name)})
    operator_manifest = build_mainline_operator_manifest()
    runtime_root = Path(__file__).resolve().parents[1] / "runtime"
    runtime_sources = (
        "execution_service.py", "node_attempt_executor.py", "project_node_runner.py", "reconciliation.py",
    )
    build_digest = typed_canonical_hash(
        {
            "operator_manifest_hash": operator_manifest.manifest_hash,
            "runtime_execution_service": {
                name: hashlib.sha256((runtime_root / name).read_bytes()).hexdigest()
                for name in runtime_sources
            },
            "resource_governor": hashlib.sha256(
                (Path(__file__).resolve().parents[1] / "runtime" / "resource_governor.py").read_bytes()
            ).hexdigest(),
            **({"resource_pool": hashlib.sha256(
                (Path(__file__).resolve().parents[1] / "runtime" / "resource_pool.py").read_bytes()
            ).hexdigest()} if shared_resources else {}),
        }
    )
    return (
        AuditEnvironmentManifest.capture(
            build_artifact_digest=build_digest,
            dependency_distribution_digests=dependencies,
        ),
        dependencies,
    )


def _validate_input_storage_reuse(args) -> None:
    """复用数据节点时保持输入保存选择，防止复用跳过显式物化。"""
    options = RuntimeOptions.from_namespace(args)
    roots = list(options.reuse_run_root)
    if options.reuse_failed_run_root:
        roots.append(options.reuse_failed_run_root)
    for root in roots:
        original = _load_operator_invocation(root)
        if bool(getattr(original, "persist_inputs", False)) != bool(options.persist_inputs):
            raise ValueError("复用运行的persist_inputs必须与本次一致；改变输入保存方式须重新运行数据节点")


def _write_or_verify_runtime_invocation(
    runtime_root: Path, args, *, options: RuntimeOptions | None = None,
) -> None:
    """保存正式恢复所需的不可变调用参数，不把数据库内容写入运行目录。"""
    options = options if options is not None else RuntimeOptions.from_namespace(args)
    holdout_ledger_anchor = _holdout_ledger_anchor(args)
    runtime_root.mkdir(parents=True, exist_ok=True)
    target = runtime_root / "operator-dag-invocation.json"
    source_databases = _source_database_arguments(options)
    rerun_enabled = bool(getattr(args, "runtime_rerun_parent_root", None))
    failed_reuse_root = options.reuse_failed_run_root
    required_reused_nodes = sorted(set(options.require_reused_node))
    resource_capacity = _runtime_resource_capacity(options)
    payload = {
        "contract_version": "research-operator-dag-invocation-v17",
        "plan": str(Path(args.plan).resolve()),
        "data_db": None if not args.data_db else str(Path(args.data_db).resolve()),
        "source_dbs": {
            profile: str(path) for profile, path in sorted(source_databases.items())
        },
        "minute_data_root": (
            None
            if not options.minute_data_root
            else str(Path(options.minute_data_root).resolve())
        ),
        "artifact_root": str(Path(args.artifact_root).resolve()),
        "holdout_ledger_anchor": str(holdout_ledger_anchor),
        "run_root": str(runtime_root),
        "result_store": str(Path(args.result_store).resolve()),
        "mode": options.mode,
        "workers": options.workers,
        "root_seed": args.root_seed,
        "clock": args.clock,
        "execution_engine": "unified",
        "resource_capacity": resource_capacity.to_dict(),
        "local_process_slots": _local_process_slots(options),
        "reuse_run_roots": [
            str(Path(path).resolve())
            for path in options.reuse_run_root
        ],
    }
    if options.input_snapshot_manifest:
        payload["input_snapshot_manifest"] = str(Path(options.input_snapshot_manifest).resolve())
    if required_reused_nodes:
        payload["required_reused_nodes"] = required_reused_nodes
    if failed_reuse_root:
        payload["reuse_failed_run_root"] = str(Path(failed_reuse_root).resolve())
    if rerun_enabled:
        payload["parent_run_root"] = str(Path(args.runtime_rerun_parent_root).resolve())
        payload["rerun_from_node"] = str(args.runtime_rerun_node)
    payload["resource_governance"] = (
        None
        if not options.resource_state_dir
        else {
            "state_dir": str(Path(options.resource_state_dir).resolve()),
            "process_slots": options.resource_process_slots,
            "timeout_seconds": options.resource_timeout_seconds,
            "stale_seconds": options.resource_stale_seconds,
        }
    )
    if options.no_temp_limit:
        payload["no_temp_limit"] = True
    if options.no_node_timeout:
        payload["no_node_timeout"] = True
    if options.persist_inputs:
        payload["persist_inputs"] = True
    from research_pipeline.platform.audit_mode import strict_cache_identity
    if strict_cache_identity():
        payload["strict_audit"] = True
    document = {**payload, "invocation_hash": typed_canonical_hash(payload)}
    if target.exists():
        existing = json.loads(target.read_text(encoding="utf-8"))
        if existing != document:
            raise ValueError("正式 operator DAG 恢复参数与首次调用不一致")
        return
    _write_json_atomic(target, document)


def _load_operator_invocation(run_root: str | Path) -> Namespace:
    root = Path(run_root).resolve()
    target = root / "operator-dag-invocation.json"
    payload = json.loads(target.read_text(encoding="utf-8"))
    invocation_hash = payload.pop("invocation_hash", None)
    original_payload = dict(payload)
    if "acceptance_proof" in payload:
        raise ValueError("旧 acceptance-proof invocation 不再支持；研究复现请使用项目算法测试")
    version = payload.get("contract_version")
    expected = {
        "contract_version", "plan", "data_db", "source_dbs", "minute_data_root", "artifact_root", "holdout_ledger_anchor",
        "run_root", "result_store", "mode", "workers", "root_seed", "clock",
        "execution_engine", "resource_capacity",
        "resource_governance", "local_process_slots",
    }
    if version == "research-operator-dag-invocation-v17":
        expected.add("reuse_run_roots")
        for optional in ("input_snapshot_manifest", "required_reused_nodes", "reuse_failed_run_root", "no_node_timeout", "no_temp_limit", "persist_inputs", "strict_audit"):
            if optional in payload:
                expected.add(optional)
        if "strict_audit" in payload and payload["strict_audit"] is not True:
            raise ValueError("冻结的严格审计声明无效")
        if "input_snapshot_manifest" in payload and (
            not payload["input_snapshot_manifest"] or payload.get("data_db") is not None or payload.get("source_dbs")
        ):
            raise ValueError("封存输入 invocation 不得混用数据库来源")
        if payload.get("required_reused_nodes") and not (payload.get("reuse_run_roots") or payload.get("reuse_failed_run_root")):
            raise ValueError("严格节点复用 invocation 缺少来源")
        if payload.get("reuse_run_roots") and payload.get("reuse_failed_run_root"):
            raise ValueError("完成态与失败节点复用来源互斥")
    else:
        raise ValueError("正式 operator DAG invocation 版本、路径或 hash 无效")
    if "no_temp_limit" in payload and payload["no_temp_limit"] is not True:
        raise ValueError("no_temp_limit必须为true")
    if "no_node_timeout" in payload and payload["no_node_timeout"] is not True:
        raise ValueError("无限时运行声明必须为true")
    if "persist_inputs" in payload and payload["persist_inputs"] is not True:
        raise ValueError("保存输入声明必须为true")
    if "parent_run_root" in payload or "rerun_from_node" in payload:
        expected.update({"parent_run_root", "rerun_from_node"})
    if (
        set(payload) != expected
        or
        payload.get("run_root") != str(root)
        or payload.get("execution_engine") != "unified"
        or invocation_hash != typed_canonical_hash(original_payload)
    ):
        raise ValueError("正式 operator DAG invocation 版本、路径或 hash 无效")
    source_dbs = payload.pop("source_dbs")
    reuse_run_roots = payload.pop("reuse_run_roots")
    reuse_failed_run_root = payload.pop("reuse_failed_run_root", None)
    required_reused_nodes = payload.pop("required_reused_nodes", [])
    if not isinstance(source_dbs, Mapping):
        raise ValueError("正式 operator DAG source_dbs 无效")
    if (
        not isinstance(reuse_run_roots, list)
        or any(not isinstance(path, str) or not path for path in reuse_run_roots)
    ):
        raise ValueError("正式 operator DAG reuse_run_roots 无效")
    if reuse_failed_run_root is not None and (
        not isinstance(reuse_failed_run_root, str) or not reuse_failed_run_root
    ):
        raise ValueError("正式 operator DAG reuse_failed_run_root 无效")
    if (
        not isinstance(required_reused_nodes, list)
        or any(
            not isinstance(node_id, str) or not node_id
            for node_id in required_reused_nodes
        )
        or len(set(required_reused_nodes)) != len(required_reused_nodes)
    ):
        raise ValueError("正式 operator DAG required_reused_nodes 无效")
    capacity_payload = payload.pop("resource_capacity", None)
    if not isinstance(capacity_payload, Mapping) or set(capacity_payload) != {
        "memory_bytes", "cpu_slots", "temp_bytes", "max_workers"
    }:
        raise ValueError("正式 operator DAG resource_capacity 无效")
    capacity = ResourceCapacity(**capacity_payload)
    governance = payload.pop("resource_governance", None)
    local_process_slots = payload.pop("local_process_slots")
    if local_process_slots is not None and (
        type(local_process_slots) is not int or local_process_slots <= 0 or governance is not None
    ):
        raise ValueError("正式 operator DAG local_process_slots 无效")
    if governance is not None and (
        not isinstance(governance, Mapping)
        or set(governance) != {
            "state_dir", "process_slots", "timeout_seconds", "stale_seconds"
        }
    ):
        raise ValueError("正式 operator DAG resource_governance 无效")
    parent_run_root = payload.pop("parent_run_root", None)
    rerun_from_node = payload.pop("rerun_from_node", None)
    return Namespace(
        **{key: value for key, value in payload.items() if key != "contract_version"},
        source_db=[f"{profile}={path}" for profile, path in sorted(source_dbs.items())],
        reuse_run_root=reuse_run_roots,
        reuse_failed_run_root=reuse_failed_run_root,
        require_reused_node=required_reused_nodes,
        json=True,
        runtime_resume=True,
        runtime_retry_node=None,
        runtime_rerun_parent_root=parent_run_root,
        runtime_rerun_node=rerun_from_node,
        resource_state_dir=None if governance is None else governance["state_dir"],
        resource_memory_bytes=capacity.memory_bytes,
        resource_cpu_slots=capacity.cpu_slots,
        resource_scratch_bytes=capacity.temp_bytes,
        resource_process_slots=local_process_slots if governance is None else governance["process_slots"],
        resource_timeout_seconds=None if governance is None else governance["timeout_seconds"],
        resource_stale_seconds=30.0 if governance is None else governance["stale_seconds"],
    )


def _require_original_research_identity(run_root: Path, manifest: Mapping[str, object]) -> None:
    """恢复必须绑定首次保存的研究身份，不能用同路径新计划覆盖。"""
    path = run_root / "research.identity.json"
    if not path.is_file() and not (run_root / "operator-dag-run.json").exists():
        return
    if not path.is_file() or json.loads(path.read_text(encoding="utf-8")) != dict(manifest["research_identity"]):
        raise ValueError("正式恢复的研究计划身份与首次运行不一致")


def _load_invoked_operator_graph(args, *, strict: bool = False):
    from research_pipeline.platform.audit_mode import strict_audit_scope

    # 已冻结的调用决定 DAG 缓存身份，当前审计命令只决定校验强度。
    with strict_audit_scope(strict, frozen_cache_audit=getattr(args, "strict_audit", False)):
        return load_operator_graph_research_plan(target=args.plan)


def verify_research_invocation(run_root: Path) -> None:
    """按 invocation 的冻结缓存身份严格验收原始计划和运行绑定。"""
    args = _load_operator_invocation(run_root)
    manifest, *_ = _load_invoked_operator_graph(args, strict=True)
    _require_original_research_identity(run_root, manifest)


def inspect_operator_graph(run_root: str | Path) -> dict[str, object]:
    """只读取计划闭包和 run-root，按正式身份复验 checkpoint。"""

    args = _load_operator_invocation(run_root)
    options = RuntimeOptions.from_namespace(args)
    _require_formal_execution_arguments(options)
    _manifest, _admitted, dag, _recipe, registry = _load_invoked_operator_graph(args)
    _require_original_research_identity(Path(run_root).resolve(), _manifest)
    audit, dependencies = _build_runtime_audit_environment(_recipe, strict=getattr(args, "strict_audit", False))
    service = RuntimeExecutionService(
        no_node_timeout=options.no_node_timeout,
        no_temp_limit=options.no_temp_limit,
        audit_environment=audit,
        numerical_backend_names=tuple(sorted(dependencies)),
        project_registry=(
            registry if isinstance(registry, AdmittedProjectOperatorRegistry) else None
        ),
    )
    return {
        "dag": dag,
        "checkpoints": service.inspect_checkpoints(
            dag=dag,
            run_root=run_root,
            root_seed=args.root_seed,
            fixed_clock=args.clock,
        ),
    }


def resume_operator_graph(*, run_root: str | Path, retry_node_id: str | None = None) -> dict[str, object]:
    """由公开 resume/retry-node 命令恢复正式 operator DAG。"""
    args = _load_operator_invocation(run_root)
    args.runtime_retry_node = retry_node_id
    return _execute_operator_graph(args)


def rerun_operator_graph(
    *, parent_run_root: str | Path, child_run_root: str | Path, node_id: str
) -> dict[str, object]:
    """从完整正式父运行创建独立 child invocation 并使用同一 Runtime。"""
    parent = Path(parent_run_root).resolve()
    child = Path(child_run_root).resolve()
    if child.exists():
        raise ValueError("rerun-from output-run-root 必须不存在")
    args = _load_operator_invocation(parent)
    _require_formal_execution_arguments(args)
    args.run_root = str(child)
    args.artifact_root = str(child.with_name(f"{child.name}-artifacts"))
    args.__dict__.pop("handoff_out", None)
    args.result_store = str(child.with_name(f"{child.name}-results"))
    args.runtime_resume = True
    args.runtime_retry_node = None
    args.runtime_rerun_parent_root = str(parent)
    args.runtime_rerun_node = node_id
    return _execute_operator_graph(args)


def _holdout_ledger_anchor(args) -> Path:
    """验证 rerun 血缘，并让所有后代继承根运行的 holdout 生命周期。"""

    current = args
    seen_run_roots: set[Path] = set()
    declared_anchor: Path | None = None
    while True:
        current_run_root = Path(current.run_root).resolve()
        if current_run_root in seen_run_roots:
            raise ValueError("rerun lineage 存在循环")
        seen_run_roots.add(current_run_root)

        raw_anchor = getattr(current, "holdout_ledger_anchor", None)
        if raw_anchor is not None:
            current_anchor = Path(raw_anchor).resolve()
            if declared_anchor is None:
                declared_anchor = current_anchor
            elif current_anchor != declared_anchor:
                raise ValueError("rerun lineage 的 holdout ledger anchor 冲突")

        parent_run_root = getattr(current, "runtime_rerun_parent_root", None)
        if not parent_run_root:
            root_anchor = Path(current.artifact_root).resolve()
            if declared_anchor is not None and declared_anchor != root_anchor:
                raise ValueError("rerun lineage 的根 holdout ledger anchor 冲突")
            return root_anchor

        parent = Path(parent_run_root).resolve()
        if parent in seen_run_roots:
            raise ValueError("rerun lineage 存在循环")
        try:
            current = _load_operator_invocation(parent)
        except (OSError, ValueError) as exc:
            raise ValueError(f"rerun lineage 无法加载父运行: {parent}") from exc


def _runtime_data_bundle(
    runtime_result: Mapping[str, object], run_root: str | Path
) -> Mapping[str, object]:
    """从本次 Runtime 已提交的数据工件闭合 Result 输入引用。"""

    raw_outputs = runtime_result.get("outputs")
    if not isinstance(raw_outputs, Mapping):
        raise ValueError("统一 Runtime 缺少节点输出索引")
    store = ExternalArtifactStore(
        Path(run_root).resolve() / "external-artifacts", create=False
    )
    bundles = []
    data_artifact_types = {
        "data.columnar-bundle.v1",
        "data.minute-bars.1m.v1",
    }
    for node_id, raw_node_outputs in sorted(raw_outputs.items()):
        if not isinstance(raw_node_outputs, Mapping):
            raise ValueError(f"统一 Runtime 节点输出索引无效: {node_id}")
        for port, raw_reference in sorted(raw_node_outputs.items()):
            if not isinstance(raw_reference, Mapping):
                raise ValueError(f"统一 Runtime 输出引用无效: {node_id}/{port}")
            reference = ArtifactRef.from_dict(dict(raw_reference))
            if reference.artifact_type not in data_artifact_types:
                continue
            commit = store.verify(reference.artifact_key)
            if commit.artifact_ref != reference:
                raise ValueError(f"统一 Runtime 数据输出引用漂移: {node_id}/{port}")
            payload_path = store.objects_root / commit.semantic_hash / "result.json"
            try:
                payload = json.loads(payload_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise ValueError(
                    f"统一 Runtime 数据输出不可读: {node_id}/{port}"
                ) from exc
            bundle = payload.get("data_bundle") if isinstance(payload, Mapping) else None
            if not isinstance(bundle, Mapping):
                raise ValueError(f"统一 Runtime 数据输出缺少 data_bundle: {node_id}/{port}")
            bundles.append(bundle)
    return merge_research_data_bundles(bundles)


def _write_json_atomic(path: Path, payload: Mapping[str, object]) -> None:
    write_canonical_json_atomic(path, payload, staging=path.with_suffix(f"{path.suffix}.tmp"))


def _validate_run_paths(args, *, runtime_options: RuntimeOptions | None = None) -> None:
    options = RuntimeOptions.from_namespace(args) if runtime_options is None else runtime_options
    required_reused_nodes = options.require_reused_node
    if required_reused_nodes and not (options.reuse_run_root or options.reuse_failed_run_root):
        raise ValueError("要求节点复用时必须提供 --reuse-run-root 或 --reuse-failed-run-root")
    if len(set(required_reused_nodes)) != len(required_reused_nodes):
        raise ValueError("--require-reused-node 不得重复")
    if options.reuse_failed_run_root and options.reuse_run_root:
        raise ValueError("失败 run checkpoint 复用不能与完成态跨运行复用同时启用")
    if options.reuse_failed_run_root and getattr(args, "runtime_rerun_parent_root", None):
        raise ValueError("失败 run checkpoint 复用不能与 rerun-from 同时启用")
    roles = {
        "plan_input": args.plan,
        "artifact_output": args.artifact_root,
        "run_output": args.run_root,
        "result_output": args.result_store,
    }
    if options.minute_data_root:
        roles["minute_data_input"] = options.minute_data_root
    if options.resource_state_dir:
        roles["resource_governance_output"] = options.resource_state_dir
    read_only = ["plan_input"]
    if getattr(args, "data_db", None):
        roles["database_input"] = args.data_db
        read_only.append("database_input")
    if options.input_snapshot_manifest:
        roles["input_snapshot_manifest_input"] = options.input_snapshot_manifest
        read_only.append("input_snapshot_manifest_input")
        from research_pipeline.data_plane.archived_inputs import load_archived_input_manifest

        archived = load_archived_input_manifest(options.input_snapshot_manifest)
        for request_id, entry in archived["requests"].items():
            role = f"archive_{request_id}_input"
            roles[role] = entry["root"]
            read_only.append(role)
    for index, path in enumerate(options.reuse_run_root):
        role = f"reuse_run_input_{index}"
        roles[role] = path
        read_only.append(role)
    if options.reuse_failed_run_root:
        roles["failed_reuse_run_input"] = options.reuse_failed_run_root
        read_only.append("failed_reuse_run_input")
    if options.minute_data_root:
        read_only.append("minute_data_input")
    for profile, path in sorted(_source_database_arguments(options).items()):
        role = f"source_database_input_{profile}"
        roles[role] = str(path)
        read_only.append(role)
    PathRolePolicy().validate(roles, read_only_roles=tuple(read_only))


def _validate_frozen_input_source(args, manifest: Mapping[str, object]) -> None:
    """调用来源必须与准入时冻结的来源内容相同。"""
    declared = manifest.get("input_snapshot_manifest")
    options = RuntimeOptions.from_namespace(args)
    path = options.input_snapshot_manifest
    if declared is None:
        if path:
            raise ValueError("数据库来源计划不能改用封存输入")
        return
    if not path:
        raise ValueError("封存来源计划必须提供 --input-snapshot-manifest")
    from research_pipeline.data_plane.archived_inputs import load_archived_input_manifest

    observed = load_archived_input_manifest(path)
    if observed != declared:
        raise ValueError("封存输入清单与准入计划不一致；来源改变须重新准入")
    from research_pipeline.data_plane.archived_inputs import verify_archived_input_manifest

    minute_roots = {entry["root"] for entry in observed["requests"].values() if entry["kind"] == "minute"}
    if minute_roots:
        minute_root = options.minute_data_root
        if minute_root is None or minute_roots != {str(Path(minute_root).resolve())}:
            raise ValueError("--minute-data-root 必须与冻结分钟来源一致")
    verify_archived_input_manifest(observed)


def _require_data_run_arguments(args, *, runtime_options: RuntimeOptions | None = None) -> None:
    options = RuntimeOptions.from_namespace(args) if runtime_options is None else runtime_options
    archive = options.input_snapshot_manifest
    if archive and (getattr(args, "data_db", None) or options.source_db):
        raise ValueError("--input-snapshot-manifest 与 --data-db/--source-db 互斥")
    if not archive and not getattr(args, "data_db", None):
        raise ValueError("正式数据研究需要 --data-db 或 --input-snapshot-manifest")
    missing = [
        flag
        for flag, attribute in (
            ("--result-store", "result_store"),
        )
        if not getattr(args, attribute, None)
    ]
    if missing:
        raise ValueError(f"正式数据研究缺少必需参数: {', '.join(missing)}")


def _local_process_slots(args) -> int | None:
    options = RuntimeOptions.from_namespace(args)
    if options.resource_state_dir:
        return None
    slots = options.resource_process_slots
    if slots is None and ExecutionMode(options.mode) is ExecutionMode.DETERMINISTIC_SERIAL:
        return DEFAULT_RUNTIME_LOCAL_PROCESS_SLOTS
    return slots


def _validate_resource_governance_arguments(
    args,
    *,
    required_process_slots: int = 1,
) -> ResourceCapacity:
    options = RuntimeOptions.from_namespace(args)
    capacity = _runtime_resource_capacity(options)
    if not options.resource_state_dir:
        if options.resource_timeout_seconds is not None:
            raise ValueError("resource-timeout-seconds 只能与 --resource-state-dir 一起提供")
        slots = _local_process_slots(options)
        if slots is not None and (type(slots) is not int or slots < required_process_slots):
            raise ValueError("resource-process-slots 小于已准入算子的真实进程槽要求")
        return capacity
    shared_values = (options.resource_process_slots, options.resource_timeout_seconds)
    if any(
        value is None
        or isinstance(value, bool)
        or not isinstance(value, (int, float))
        or value <= 0
        for value in shared_values
    ):
        raise ValueError(
            "显式跨进程治理必须提供正数 process-slots 和 timeout"
        )
    if options.resource_stale_seconds <= 0:
        raise ValueError("resource-stale-seconds 必须为正数")
    if int(options.resource_process_slots) < required_process_slots:
        raise ValueError("resource-process-slots 小于已准入算子的真实进程槽要求")
    return capacity


def _build_resource_governor(
    options: RuntimeOptions,
    capacity: ResourceCapacity,
) -> ResourceGovernor | None:
    if not options.resource_state_dir:
        return None
    from research_pipeline.runtime.resource_pool import ResourceGovernor, ResourceGovernorConfig

    config = ResourceGovernorConfig(
        Path(options.resource_state_dir),
        ResourceVector(
            capacity.memory_bytes,
            capacity.cpu_slots,
            capacity.temp_bytes,
            options.resource_process_slots,
        ),
        stale_after_seconds=options.resource_stale_seconds,
    )
    return ResourceGovernor(config)


def _runtime_resource_capacity(args) -> ResourceCapacity:
    options = RuntimeOptions.from_namespace(args)
    memory_bytes = options.resource_memory_bytes
    cpu_slots = options.resource_cpu_slots
    scratch_bytes = options.resource_scratch_bytes
    memory_bytes = (
        DEFAULT_RUNTIME_MEMORY_BYTES if memory_bytes is None else memory_bytes
    )
    cpu_slots = DEFAULT_RUNTIME_CPU_SLOTS if cpu_slots is None else cpu_slots
    scratch_bytes = (
        DEFAULT_RUNTIME_SCRATCH_BYTES if scratch_bytes is None else scratch_bytes
    )
    return ResourceCapacity(
        memory_bytes=memory_bytes,
        cpu_slots=cpu_slots,
        temp_bytes=None if options.no_temp_limit else scratch_bytes,
        max_workers=cpu_slots,
    )


def _require_formal_execution_arguments(args) -> None:
    options = RuntimeOptions.from_namespace(args)
    workers = options.workers
    mode = ExecutionMode(options.mode)
    if workers is not None and (type(workers) is not int or workers < 1):
        raise ValueError("workers 必须是正整数")
    if mode is ExecutionMode.DETERMINISTIC_SERIAL and workers not in (None, 1):
        raise ValueError("deterministic_serial 模式要求 workers=1；并行请显式选择并行模式")


def _resolve_worker_count(
    *,
    requested: int | None,
    mode: str,
    dag,
    capacity: ResourceCapacity,
    registry=None,
) -> int:
    if requested is not None and (type(requested) is not int or requested < 1):
        raise ValueError("workers 必须是正整数")
    ExecutionMode(mode)

    worker_limit = min(capacity.cpu_slots, capacity.max_workers)
    if requested is not None and requested > worker_limit:
        raise ValueError("workers 超过本次 CPU 或 max_workers 容量")
    return 1 if requested is None else requested


def _source_database_arguments(args) -> dict[str, Path]:
    raw_values = RuntimeOptions.from_namespace(args).source_db
    if not isinstance(raw_values, (list, tuple)):
        raise ValueError("source-db 参数必须可重复传入")
    result: dict[str, Path] = {}
    for raw in raw_values:
        if not isinstance(raw, str) or "=" not in raw:
            raise ValueError("source-db 必须使用 PROFILE=PATH")
        profile, path_text = raw.split("=", 1)
        profile = profile.strip()
        if not profile or profile == "source" or profile in result:
            raise ValueError("source-db profile 必须非空、唯一且不能覆盖 source")
        path = Path(path_text).resolve()
        if not path.is_file():
            raise ValueError(f"source-db 不存在: {profile}")
        result[profile] = path
    return result


def _mapping(value: object, field: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError(f"{field} 必须是对象")
    return value


__all__ = ["_execute", "resume_operator_graph", "rerun_operator_graph"]
