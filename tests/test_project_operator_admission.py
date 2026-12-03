from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from observation_package_support import copy_observation_package
from research_pipeline.extensions import (
    AdmittedProjectOperatorRegistry,
    ExtensionError,
    OperatorGraphRecipe,
    OperatorNodeRecipe,
    OperatorSpec,
    PortSpec,
    build_admitted_operator_registry,
    compile_project_operator_bundle,
    project_source_hash,
)
from research_pipeline.packages import (
    compile_research_package,
    load_research_package,
)
from research_pipeline.cli.parser import build_parser
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.metric_contracts import MetricReachabilityProof
from research_pipeline.runtime.operator_registry import (
    build_mainline_operator_registry,
    compile_operator_graph_dag,
)


def _bundle(
    root: Path,
    *,
    project_id: str = "analyst-revision",
    operator_id: str = "research.event.analyst_revision",
) -> Path:
    source = root / f"source-{project_id}-{operator_id.replace('.', '-')}"
    source.mkdir(parents=True)
    (source / "operator.py").write_text(
        "def run(context, inputs, output):\n    return {'status': 'ok'}\n",
        encoding="utf-8",
    )
    spec = OperatorSpec.build(
        operator_id=operator_id,
        operator_version="1.0.0",
        input_ports=(),
        output_ports=(PortSpec("statistics", "project.test-statistics.v1"),),
        parameters=(),
        strategy_roles=(),
        resource_profile={
            "memory_bytes": 64 * 1024 * 1024,
            "cpu_slots": 1,
            "temp_bytes": 64 * 1024 * 1024,
            "wall_seconds": 60,
        },
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    return compile_project_operator_bundle(
        source_root=source,
        output_root=root / "bundles",
        project_id=project_id,
        operator_spec=spec,
        entry_module="operator",
        entry_function="run",
        dependency_lock={},
        registered_operator_specs=build_mainline_operator_registry().operator_specs,
        project_artifact_types=("project.test-statistics.v1",),
    )


def test_explicit_bundle_enters_typed_dag_without_scanning_current_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bundle = _bundle(tmp_path)
    unrelated = tmp_path / "unrelated-working-directory"
    unrelated.mkdir()
    (unrelated / "operator.py").write_text("raise RuntimeError('不得扫描')\n", encoding="utf-8")
    monkeypatch.chdir(unrelated)

    registry = build_admitted_operator_registry(
        (bundle,), builtin_registry=build_mainline_operator_registry()
    )
    assert isinstance(registry, AdmittedProjectOperatorRegistry)
    recipe = OperatorGraphRecipe.build(
        graph_id="analyst_revision_graph",
        nodes=(
            OperatorNodeRecipe(
                "analysis",
                "research.event.analyst_revision",
                "1.0.0",
                (),
                {},
                (),
            ),
        ),
    )
    admitted = registry.admit(recipe)
    proof_payload = {
        "metric_ref": "research.test.project@1.0.0",
        "definition_digest": "1" * 64,
        "producer_node_id": "analysis",
        "producer_port": "statistics",
        "artifact_type": "project.test-statistics.v1",
        "result_table_id": "contract_fixture",
        "result_schema_id": "project.test-statistics.metrics.v1",
        "result_path_prefix": "contract-fixture",
        "contract_version": "research-metric-reachability-v2",
    }
    dag = compile_operator_graph_dag(
        SimpleNamespace(
            recipe=recipe,
            topological_order=admitted.topological_order,
            registry_hash=admitted.registry_hash,
            admission_hash=admitted.admission_hash,
            root_seed=7,
            fixed_clock="2026-08-03T09:00:00+08:00",
            metric_proofs=(MetricReachabilityProof(
                **proof_payload,
                proof_digest=typed_canonical_hash(proof_payload),
            ),),
        ),
        registry,
    )

    node = dag.nodes[0]
    assert node.implementation_id.startswith("project.operator.")
    assert tuple(registry.implementation_identities) == (node.implementation_id,)
    assert registry.bundle_hashes == (bundle.name,)


def test_empty_bundle_input_preserves_builtin_registry_identity() -> None:
    builtin = build_mainline_operator_registry()
    combined = build_admitted_operator_registry((), builtin_registry=builtin)
    assert combined is builtin
    assert combined.registry_hash == builtin.registry_hash


def test_admission_rejects_cross_project_duplicate_and_builtin_override(tmp_path: Path) -> None:
    first = _bundle(tmp_path / "a", project_id="project-a", operator_id="research.project.alpha")
    second = _bundle(tmp_path / "b", project_id="project-b", operator_id="research.project.beta")
    with pytest.raises(ExtensionError, match="同一 project_id"):
        build_admitted_operator_registry(
            (first, second), builtin_registry=build_mainline_operator_registry()
        )
    with pytest.raises(ExtensionError, match="不得重复"):
        build_admitted_operator_registry(
            (first, first), builtin_registry=build_mainline_operator_registry()
        )

    override = _bundle(
        tmp_path / "override",
        project_id="project-a",
        operator_id="data.catalog.admission",
    )
    with pytest.raises(ExtensionError, match="不得覆盖内置算子"):
        build_admitted_operator_registry(
            (override,), builtin_registry=build_mainline_operator_registry()
        )


def test_admission_rechecks_bundle_hash_and_expected_project(tmp_path: Path) -> None:
    bundle = _bundle(tmp_path, project_id="project-a")
    with pytest.raises(ExtensionError, match="预期 project_id"):
        build_admitted_operator_registry(
            (bundle,),
            builtin_registry=build_mainline_operator_registry(),
            expected_project_id="project-b",
        )
    (bundle / "sources" / "operator.py").write_text("def run(*args):\n    return 2\n", encoding="utf-8")
    with pytest.raises(ExtensionError, match="源码漂移"):
        build_admitted_operator_registry(
            (bundle,), builtin_registry=build_mainline_operator_registry()
        )


def test_project_bundle_identity_enters_package_plan_and_changes_with_code(tmp_path: Path) -> None:
    package_root = copy_observation_package(tmp_path / "package")
    spec_path = package_root / "spec" / "research.yaml"
    spec_path.write_text(
        spec_path.read_text(encoding="utf-8").replace(
            "operator_id: data.columnar.materialize",
            "operator_id: research.event.analyst_revision",
        ),
        encoding="utf-8",
    )
    package = load_research_package(package_root)

    plans = []
    dags = []
    for index, body in enumerate(("return {'version': 1}", "return {'version': 2}"), start=1):
        source = tmp_path / f"materialize-source-{index}"
        source.mkdir()
        (source / "operator.py").write_text(
            f"def run(context, inputs, output):\n    {body}\n",
            encoding="utf-8",
        )
        project_spec = OperatorSpec.build(
            operator_id="research.event.analyst_revision",
            operator_version="1.0.0",
            input_ports=(),
            output_ports=(PortSpec("data", "data.columnar-bundle.v1"),),
            parameters=(),
            strategy_roles=(),
            resource_profile={
                "memory_bytes": 64 * 1024 * 1024,
                "cpu_slots": 1,
                "temp_bytes": 64 * 1024 * 1024,
                "wall_seconds": 60,
            },
            determinism_mode="deterministic",
            seed_policy="none",
            code_hash=project_source_hash(source),
            pit_capabilities=("pit.as_of.v1",),
        )
        bundle = compile_project_operator_bundle(
            source_root=source,
            output_root=tmp_path / f"materialize-bundles-{index}",
            project_id="analyst-revision",
            operator_spec=project_spec,
            entry_module="operator",
            entry_function="run",
            dependency_lock={},
            registered_operator_specs=build_mainline_operator_registry().operator_specs,
        )
        registry = build_admitted_operator_registry(
            (bundle,), builtin_registry=build_mainline_operator_registry()
        )
        plan = compile_research_package(package, admission=registry)
        plans.append(plan)
        dags.append(compile_operator_graph_dag(plan, registry))
        assert plan.project_id == "analyst-revision"
        assert plan.project_bundle_hashes == (bundle.name,)
        assert plan.payload()["project_admission"]["bundle_hashes"] == [bundle.name]

    assert plans[0].plan_hash != plans[1].plan_hash
    project_node_ids = [
        next(node.implementation_id for node in dag.nodes if node.node_id == "data_plane")
        for dag in dags
    ]
    assert project_node_ids[0] != project_node_ids[1]


def test_cli_exposes_bundle_only_for_lint_and_admit_stages() -> None:
    parser = build_parser()
    for command in ("lint", "admit"):
        arguments = [
            "package", command, "--package", "pkg",
            "--extension-bundle", "bundle",
        ]
        args = parser.parse_args(arguments)
        assert args.package_command == command
        assert args.extension_bundle == ["bundle"]
