"""不可变节点引用保留嵌套请求与查询时点身份。"""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.operator_contracts import (
    OperatorGraphRecipe, OperatorNodeRecipe, StrategyRole, StrategySelection,
)
from research_pipeline.runtime import operator_registry
import test_startup_simplification as startup_support

startup_manifest = startup_support.startup_manifest
explicit_startup_registry = startup_support.explicit_startup_registry
package_root = startup_support.package_root
publish_inputs = startup_support.publish_inputs


def _node(parameters, strategies=()):
    return OperatorNodeRecipe("sample", "research.sample", "1.0.0", (), parameters, strategies)


def _plan(request_ids):
    return SimpleNamespace(
        request_ids=tuple(request_ids),
        queries=tuple(SimpleNamespace(to_dict=lambda request=request: {
            "dataset": request, "as_of": "2026-10-26",
        }) for request in request_ids),
        root_seed=7, fixed_clock="2026-10-27T00:00:00+08:00",
    )


def test_freeze_collects_nested_and_strategy_requests():
    strategy = StrategySelection(StrategyRole.RANKING, "rank.sample", "1.0.0", {
        "nested": [{"ranking_request_id": "ranking"}],
    })
    node = _node({
        "request_id": "prices",
        "nested": [{"feature_request_ids": ["features", "prices"]},
                   {"inner": {"request_ids": ["labels"]}}],
        "non_reference": "unconsumed",
    }, (strategy,))
    assert node.declared_request_ids == ("features", "labels", "prices", "ranking")
    assert node.content_hash == typed_canonical_hash(node.to_dict())
    plan = _plan(node.declared_request_ids)
    assert operator_registry._node_configuration_hash(plan, node) == typed_canonical_hash({
        "identity_projection": operator_registry.NODE_IDENTITY_PROJECTION_CURRENT,
        "node_content_hash": typed_canonical_hash(node.to_dict()),
        "root_seed": plan.root_seed,
        "fixed_clock": plan.fixed_clock,
        "requests": [{"request_id": request, "query": query.to_dict()}
                     for request, query in zip(plan.request_ids, plan.queries, strict=True)],
    })


def test_compilation_uses_frozen_identity_without_expansion_or_scan(monkeypatch, publish_inputs):
    plan = publish_inputs["plan"]
    expected = publish_inputs["dag"]

    def forbidden(*args, **kwargs):
        raise AssertionError("配置身份不得再次展开或扫描不可变节点")

    monkeypatch.setattr(OperatorNodeRecipe, "to_dict", forbidden)
    actual = operator_registry.compile_operator_graph_dag(plan, publish_inputs["registry"])
    assert actual == expected


def test_frozen_requests_are_isolated_and_recomputed_on_replace():
    raw = {"nested": [{"input_request_id": "prices"}]}
    node = _node(raw)
    original = node.content_hash
    raw["nested"][0]["input_request_id"] = "future"
    assert node.declared_request_ids == ("prices",)
    assert node.content_hash == original
    changed = replace(node, parameters=raw)
    assert changed.declared_request_ids == ("future",)
    assert changed.content_hash != original
    strategy = StrategySelection(StrategyRole.RANKING, "rank.sample", "1.0.0", {"request_id": "ranking"})
    assert replace(node, strategies=(strategy,)).declared_request_ids == ("prices", "ranking")


def test_nested_unknown_request_still_rejected():
    node = _node({"nested": [{"future_request_ids": ["unbound"]}]})
    with pytest.raises(ValueError, match="未知 request_id"):
        operator_registry._node_configuration_hash(_plan(("prices",)), node)


def test_frozen_configuration_binds_pit_clock_seed_and_parameter_values():
    node = _node({"nested": [{"request_id": "prices"}], "rules": [{"limit": 10}]})
    plan = _plan(("prices", "sibling"))
    expected = operator_registry._node_configuration_hash(plan, node)
    assert expected != operator_registry._node_configuration_hash(plan, replace(node, parameters={
        "nested": [{"request_id": "prices"}], "rules": [{"limit": 11}],
    }))
    for field, value in (("root_seed", 8), ("fixed_clock", "2026-10-28T00:00:00+08:00")):
        changed = SimpleNamespace(**{**vars(plan), field: value})
        assert operator_registry._node_configuration_hash(changed, node) != expected
    plan.queries = (SimpleNamespace(to_dict=lambda: {"dataset": "prices", "as_of": "2026-10-27"}), plan.queries[1])
    assert operator_registry._node_configuration_hash(plan, node) != expected
    plan = _plan(("prices", "sibling"))
    plan.queries = (plan.queries[0], SimpleNamespace(to_dict=lambda: {"dataset": "sibling", "as_of": "2099-01-01"}))
    assert operator_registry._node_configuration_hash(plan, node) == expected


def test_cached_binding_does_not_change_recipe_content_identity():
    node = _node({"request_id": "prices"})
    recipe = OperatorGraphRecipe.build(graph_id="sample", nodes=(node,))
    assert OperatorGraphRecipe.from_dict(recipe.payload()).recipe_hash == recipe.recipe_hash
