from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from observation_package_support import copy_observation_package
from research_pipeline.results import load_result_context
from research_pipeline.packages import (
    MetricContract,
    OperatorGraphPlan,
    ResearchPackage,
    ResearchPackageError,
    compare_research_package_results,
    compile_research_package,
    initialize_research_package,
    load_research_package,
)
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.metric_contracts import (
    MetricDefinition,
    MetricReachabilityProof,
    UnknownMetricError,
    build_mainline_metric_registry,
)
from research_pipeline.results import ResultSpec, ResultTableSpec
from research_pipeline.runtime.operator_registry import (
    build_mainline_operator_registry,
)
from test_result_bundle import _finalize


def _package(tmp_path: Path):
    root = copy_observation_package(tmp_path / "package")
    package = load_research_package(root)
    plan = compile_research_package(
        package,
        admission=build_mainline_operator_registry(),
    )
    return root, package, plan


def _package_for_current_result(tmp_path: Path):
    _, base, base_plan = _package(tmp_path)
    metric_ref = "data.row_count@1.0.0"
    metric_contract = MetricContract.build(
        contract_id="package-current-result",
        version="1.0.0",
        metrics=(metric_ref,),
        semantics={metric_ref: "正式数据记录数"},
    )
    package = ResearchPackage.build(
        package_slug=base.package_slug,
        display_name=base.display_name,
        package_version=base.package_version,
        builder_id=base.builder_id,
        sources=base.sources,
        localizations=base.localizations,
        metric_contract=metric_contract,
        claim_contract=base.claim_contract,
        spec_payload=base.spec_payload,
    )
    definition = build_mainline_metric_registry().require(metric_ref)
    proof = MetricReachabilityProof.build(
        definition,
        (
            "statistics",
            "statistics",
            "data.columnar-bundle.v1",
        ),
        (
            "primary_statistics",
            "data.columnar-bundle.metrics.v1",
            "statistics",
        ),
    )
    result_spec = ResultSpec.build(
        (
            ResultTableSpec(
                "primary_statistics",
                "primary",
                "statistics",
                "statistics",
                "data.columnar-bundle.v1",
                "data.columnar-bundle.metrics.v1",
                "statistics",
            ),
        )
    )
    plan = OperatorGraphPlan.build(
        research_id=base_plan.research_id,
        package_hash=package.package_hash,
        request_ids=base_plan.request_ids,
        queries=base_plan.queries,
        recipe=base_plan.recipe,
        topological_order=base_plan.topological_order,
        registry_hash=base_plan.registry_hash,
        admission_hash=base_plan.admission_hash,
        metric_proofs=(proof,),
        result_spec=result_spec,
        root_seed=base_plan.root_seed,
        fixed_clock=base_plan.fixed_clock,
        research_semantics=base_plan.research_semantics,
    )
    return package, plan


def test_project_metric_is_composed_only_for_current_package(tmp_path: Path) -> None:
    _, base, _ = _package(tmp_path / "base")
    definition = MetricDefinition.build(
        metric_id="project.fixture_row_count",
        version="1.0.0",
        input_artifact_type="data.columnar-bundle.v1",
        result_schema_id="data.columnar-bundle.metrics.v1",
        output_schema={"value": "float64"},
        unit="rows",
        frequency="dataset_snapshot",
        annualization_policy="none",
        risk_free_rate_policy="not_applicable",
        null_policy="forbid",
        direction="neutral",
        implementation_ref="project.fixture_row_count.value",
        implementation_digest="d" * 64,
        measurement_semantics={
            "quantity": "fixture_row_count",
            "numerator": "fixture_rows",
            "denominator": "not_applicable",
            "observation_timing": "fixture_commit",
            "aggregation": "sum",
        },
    )
    metric_contract = MetricContract.build(
        contract_id="project-fixture-metric",
        version="1.0.0",
        metrics=(definition.metric_ref,),
        semantics={definition.metric_ref: "当前项目自有行数计算"},
    )
    package = ResearchPackage.build(
        package_slug=base.package_slug,
        display_name=base.display_name,
        package_version=base.package_version,
        builder_id=base.builder_id,
        sources=base.sources,
        localizations=base.localizations,
        metric_contract=metric_contract,
        claim_contract=base.claim_contract,
        spec_payload={**base.spec_payload, "metric_definitions": [definition.to_dict()]},
    )

    plan = compile_research_package(
        package,
        admission=build_mainline_operator_registry(),
    )

    assert plan.metric_proofs[0].metric_ref == definition.metric_ref
    assert tuple(item.metric_ref for item in plan.metric_proofs) == (
        definition.metric_ref,
    )
    with pytest.raises(UnknownMetricError):
        build_mainline_metric_registry().require(definition.metric_ref)
    base_plan = compile_research_package(
        base,
        admission=build_mainline_operator_registry(),
    )
    assert tuple(item.metric_ref for item in base_plan.metric_proofs) == (
        "data.row_count@1.0.0",
    )


def test_explicit_package_load_compile_is_immutable_and_deterministic(tmp_path) -> None:
    _, package, plan = _package(tmp_path)
    assert package.package_id.startswith("research_package_")
    assert package.builder_id == "operator_graph_plan_v1"
    assert plan.queries[0].dataset_id == "cn_equity.daily_bar"
    assert plan.queries[0].field_ids[0] == "fld_equity_daily_date"
    assert compile_research_package(
        package,
        admission=build_mainline_operator_registry(),
    ).plan_hash == plan.plan_hash
    with pytest.raises(TypeError):
        package.spec_payload["research_id"] = "changed"


def test_package_init_supports_recommended_nested_project_root(tmp_path) -> None:
    root = initialize_research_package(
        tmp_path / "research_packages" / "projects" / "example"
    )

    assert root.parent.name == "projects"
    assert set(path.relative_to(root).as_posix() for path in root.rglob("*.yaml")) == {
        "package.yaml", "localization.yaml", "sources/sources.yaml", "spec/research.yaml",
    }
    with pytest.raises(ResearchPackageError, match="sources/sources.yaml.sources"):
        load_research_package(root)


def test_public_template_has_only_unfilled_project_facts(tmp_path) -> None:
    root = initialize_research_package(tmp_path / "draft")
    package = yaml.safe_load((root / "package.yaml").read_text(encoding="utf-8"))
    spec = yaml.safe_load((root / "spec/research.yaml").read_text(encoding="utf-8"))
    assert package["package_slug"] is None
    assert package["display_name"] is None
    assert package["metric_contract"]["metrics"] == []
    assert package["metric_contract"]["semantics"] == {}
    assert package["claim_contract"]["allowed_claim_levels"] == []
    assert spec["research_id"] is None
    assert spec["as_of"] is None
    assert spec["requests"] == []
    assert spec["graph"]["nodes"] == []
    assert spec["result"]["tables"] == []
    assert yaml.safe_load((root / "sources/sources.yaml").read_text(encoding="utf-8")) == {"sources": []}
    assert yaml.safe_load((root / "localization.yaml").read_text(encoding="utf-8")) == {"decisions": []}


def test_package_uses_current_result_for_consumers(tmp_path) -> None:
    package, plan = _package_for_current_result(tmp_path / "package-case")
    run_root, result_store, _, _, result_directory, _ = _finalize(
        tmp_path,
        package_hash=package.package_hash,
        plan_hash=plan.plan_hash,
        result_spec=plan.result_spec,
        metric_proofs=plan.metric_proofs,
    )
    context = load_result_context(result_directory, result_store=result_store)

    comparison = compare_research_package_results(
        package,
        plan,
        context,
        context,
    )
    assert comparison.comparable


def test_package_fails_closed_for_unknown_builder_and_identity(tmp_path) -> None:
    root, package, plan = _package(tmp_path)
    package_yaml = yaml.safe_load((root / "package.yaml").read_text(encoding="utf-8"))
    package_yaml["builder_id"] = "unregistered"
    (root / "package.yaml").write_text(
        yaml.safe_dump(package_yaml, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    unknown = load_research_package(root)
    with pytest.raises(ResearchPackageError, match="未登记"):
        compile_research_package(
            unknown,
            admission=build_mainline_operator_registry(),
        )

    _, result_store, _, _, result_directory, _ = _finalize(tmp_path)
    context = load_result_context(result_directory, result_store=result_store)
    with pytest.raises(ResearchPackageError, match="Result 未绑定"):
        compare_research_package_results(package, plan, context, context)


def test_package_source_tree_has_no_legacy_facade_imports() -> None:
    root = Path(__file__).resolve().parents[1] / "src/research_pipeline/packages"
    source = "\n".join(path.read_text(encoding="utf-8") for path in root.glob("*.py"))
    assert "research_pipeline.v2" not in source
    assert "research_pipeline.projects" not in source
    assert "research_pipeline.data." not in source

def test_named_universe_compiles_to_same_query():
    from research_pipeline.packages.compiler import compile_query_requests
    from observation_package_support import OBSERVATION_PACKAGE

    spec = yaml.safe_load((OBSERVATION_PACKAGE / "spec/research.yaml").read_text(encoding="utf-8"))
    request = dict(spec["requests"][0])
    expected = compile_query_requests([request], as_of=spec["as_of"])
    pool = request.pop("universe")
    request["universe_ref"] = "market"
    assert compile_query_requests([request], as_of=spec["as_of"], universes={"market": pool}) == expected
    with pytest.raises(ResearchPackageError, match="股票池引用"):
        compile_query_requests([request], as_of=spec["as_of"])
    with pytest.raises(ResearchPackageError, match="股票池引用"):
        compile_query_requests([{**request, "universe": pool}], as_of=spec["as_of"], universes={"market": pool})
