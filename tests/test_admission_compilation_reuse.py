"""准入复用编译结果时保留身份、冻结和错误拒绝。"""
from __future__ import annotations

from copy import deepcopy
import json
from types import MappingProxyType

import pytest

from research_pipeline.packages import compile_research_package
from research_pipeline.packages import operator_graph
from research_pipeline.packages.models import ResearchPackage, ResearchPackageError
from research_pipeline.platform.operator_contracts import (
    OperatorContractError, OperatorGraphRecipe,
)
from research_pipeline.platform.metric_contracts import MetricDefinition
from test_operator_graph_contracts import _package, _recipe, _registry


PLATFORM = {
    "catalog_hash": "1" * 64,
    "pit_contract_hash": "2" * 64,
    "drift_proof_hash": "3" * 64,
    "execution_estimates_hash": "4" * 64,
}


def _graph(parameters=None):
    return {
        "contract_version": "research-operator-graph-recipe-v1",
        "graph_id": "research.admission",
        "nodes": [{
            "node_id": "data",
            "operator_id": "data.columnar.materialize",
            "operator_version": "1.0.0",
            "inputs": (),
            "parameters": parameters or {"request_ids": ("prices",)},
            "strategies": (),
        }],
    }


def _injected_recipe(graph, platform=None):
    return OperatorGraphRecipe.from_dict(
        operator_graph._inject_platform_catalog_admission(
            graph, request_ids=("prices",), platform_admission=platform,
        )
    )


def test_platform_injection_preserves_frozen_parameters_without_expanding():
    rows = (("000001.XSHE", "2018-01-02", "close"),)
    parameters = MappingProxyType({"key_rows": rows})
    graph = _graph(parameters)

    injected = operator_graph._inject_platform_catalog_admission(
        graph, request_ids=("prices",), platform_admission=PLATFORM,
    )
    assert injected["nodes"][0]["parameters"] is parameters
    recipe = OperatorGraphRecipe.from_dict(injected)
    assert recipe.nodes[0].parameters["key_rows"] == rows
    assert graph["nodes"][0]["inputs"] == ()
    assert len(graph["nodes"]) == 1
    with pytest.raises(TypeError):
        recipe.nodes[0].parameters["key_rows"] = ()


def test_expanded_and_shallow_graphs_have_identical_recipe_identity():
    graph = _graph({"key_rows": (("000001.XSHE", "2018-01-02"),)})
    expanded = json.loads(json.dumps(graph))
    assert _injected_recipe(graph, PLATFORM).to_dict() == _injected_recipe(expanded, PLATFORM).to_dict()


def test_repeated_injection_observes_current_platform_and_mutable_parameters():
    graph = _graph({"key_rows": [["000001.XSHE", "2018-01-02"]]})
    first = _injected_recipe(graph)
    admitted = _injected_recipe(graph, PLATFORM)
    assert first.recipe_hash != admitted.recipe_hash
    assert dict(admitted.nodes[1].parameters) == {"request_ids": ("prices",), **PLATFORM}
    graph["nodes"][0]["parameters"]["key_rows"][0][1] = "2018-01-03"
    changed = _injected_recipe(graph, PLATFORM)
    assert changed.recipe_hash != admitted.recipe_hash
    assert admitted.nodes[0].parameters["key_rows"] == (("000001.XSHE", "2018-01-02"),)
    assert graph["nodes"][0]["inputs"] == ()


@pytest.mark.parametrize("platform", [
    {}, {**PLATFORM, "extra": "5" * 64},
    {**PLATFORM, "pit_contract_hash": "x" * 64},
    {**PLATFORM, "catalog_hash": "1" * 63},
])
def test_platform_injection_rejects_invalid_identity(platform):
    with pytest.raises(ResearchPackageError, match="平台 Catalog admission"):
        _injected_recipe(_graph(), platform)


@pytest.mark.parametrize("inputs", [None, "", ({"input_port": "admission"},)])
def test_platform_injection_rejects_declared_data_inputs(inputs):
    graph = _graph()
    graph["nodes"][0]["inputs"] = inputs
    with pytest.raises(ResearchPackageError, match="inputs|admission 输入"):
        _injected_recipe(graph, PLATFORM)


@pytest.mark.parametrize("change", ["unknown_field", "executable_parameter", "reserved_id", "declared_platform"])
def test_shallow_graph_preserves_node_rejection(change):
    graph = _graph()
    node = graph["nodes"][0]
    if change == "unknown_field":
        node["unknown"] = True
    elif change == "executable_parameter":
        node["parameters"] = {"sql": "select 1"}
    elif change == "reserved_id":
        node["node_id"] = "platform.catalog.admission"
    else:
        node["operator_id"] = "data.catalog.admission"
    with pytest.raises((ResearchPackageError, OperatorContractError)):
        _injected_recipe(graph, PLATFORM)


def _with_metric(package):
    metric = MetricDefinition.build(
        metric_id="portfolio.target_count", version="1.0.0",
        input_artifact_type="research.target_holdings.v1",
        result_schema_id="research.target-holdings.metrics.v1",
        output_schema={"value": "int64"}, unit="count", frequency="daily",
        annualization_policy="none", risk_free_rate_policy="not_applicable",
        null_policy="forbid", direction="neutral",
        implementation_ref="test.target_count", implementation_digest="5" * 64,
        measurement_semantics={
            "quantity": "target_count", "numerator": "target_count",
            "denominator": "one", "observation_timing": "after_target",
            "aggregation": "count",
        },
    )
    return ResearchPackage.build(
        package_slug=package.package_slug, display_name=package.display_name,
        package_version=package.package_version, builder_id=package.builder_id,
        sources=package.sources, localizations=package.localizations,
        metric_contract=package.metric_contract, claim_contract=package.claim_contract,
        spec_payload={**package.spec_payload, "metric_definitions": [metric.to_dict()]},
    )


def test_second_compilation_still_admits_registry_and_checks_parameters(monkeypatch):
    registry = _registry()
    package = _package(_recipe())
    package = _with_metric(package)
    original_admit = type(registry).admit
    calls = []

    def record_admit(self, recipe):
        calls.append(recipe.recipe_hash)
        return original_admit(self, recipe)

    monkeypatch.setattr(type(registry), "admit", record_admit)
    first = compile_research_package(package, admission=registry)
    second = compile_research_package(package, admission=registry, platform_admission=PLATFORM)
    assert len(calls) == 2
    assert first.payload() == second.payload()
    original_graph = deepcopy(_recipe().payload())
    original_graph["nodes"][0]["parameters"]["lookback_sessions"] = "invalid"
    invalid_package = _package(OperatorGraphRecipe.from_dict(original_graph))
    with pytest.raises(ResearchPackageError, match="lookback_sessions"):
        compile_research_package(invalid_package, admission=registry, platform_admission=PLATFORM)


@pytest.mark.parametrize("reject_final", [False, True])
def test_synthetic_admission_recompiles_queries_and_keeps_final_registry_gate(monkeypatch, reject_final):
    registry = _registry()
    package = _package(_recipe())
    package = _with_metric(package)
    provisional = compile_research_package(package, admission=registry)
    queries = dict(zip(provisional.request_ids, provisional.queries, strict=True))
    assert tuple(queries) == ("daily_bar",)
    assert queries["daily_bar"].dataset_id == "cn_equity.daily_bar"
    original_admit = type(registry).admit
    admitted_recipes = []

    def final_admit(self, recipe):
        admitted_recipes.append(recipe)
        assert recipe == provisional.recipe
        if reject_final:
            raise OperatorContractError("正式 registry 拒绝")
        return original_admit(self, recipe)

    monkeypatch.setattr(type(registry), "admit", final_admit)
    if reject_final:
        with pytest.raises(ResearchPackageError, match="正式 registry 拒绝"):
            compile_research_package(package, admission=registry, platform_admission=PLATFORM)
    else:
        final = compile_research_package(package, admission=registry, platform_admission=PLATFORM)
        assert dict(zip(final.request_ids, final.queries, strict=True)) == queries
        assert final.payload() == provisional.payload()
    assert len(admitted_recipes) == 1
