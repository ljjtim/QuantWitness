"""大参数字段复用仍逐值隔离、收集请求并验证内容身份。"""
from copy import deepcopy
from types import MappingProxyType

import pytest

from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.operator_contracts import (
    OperatorContractError, OperatorNodeRecipe, StrategyRole, StrategySelection,
)


def _node(parameters, strategies=()):
    return OperatorNodeRecipe("sample", "project.sample", "1.0.0", (), parameters, strategies)


@pytest.mark.parametrize("field_count", [0, 200])
def test_repeated_fields_keep_distinct_values_requests_and_input_isolation(field_count):
    raw = {f"field_{index}": index for index in range(field_count)}
    raw["rows"] = [
        {"value": [True, 1, 1.0, -0.0, None, "中文"], "input_request_ids": ["prices"]},
        {"value": [False, 2, 2.0, 0.0, None, "中文"], "input_request_ids": ["features"]},
        {"nested": {"request_id": "labels"}, "notrequest_id": "not_bound"},
    ]
    expected = deepcopy(raw)
    strategy_raw = {"rows": [{"input_request_ids": ["ranking"]}]}
    strategy = StrategySelection(StrategyRole.RANKING, "rank.sample", "1.0.0", strategy_raw)
    node = _node(MappingProxyType(raw), (strategy,))
    expected_identity = typed_canonical_hash({
        "node_id": "sample", "operator_id": "project.sample", "operator_version": "1.0.0",
        "inputs": [], "parameters": expected, "strategies": [strategy.to_dict()],
    })
    raw["rows"][0]["value"].append(99)
    raw["rows"][1]["input_request_ids"].append("future")
    strategy_raw["rows"][0]["input_request_ids"].append("future_strategy")
    assert node.to_dict()["parameters"] == expected
    assert node.content_hash == expected_identity
    assert node.declared_request_ids == ("features", "labels", "prices", "ranking")
    independent = OperatorNodeRecipe.from_dict(node.to_dict())
    assert independent.content_hash == expected_identity
    assert independent.declared_request_ids == node.declared_request_ids
    exported = node.to_dict()
    exported["parameters"]["rows"][0]["value"].append(100)
    assert node.to_dict()["parameters"] == expected
    changed = OperatorNodeRecipe.from_dict(exported)
    assert changed.content_hash != expected_identity


@pytest.mark.parametrize("field_count", [0, 200])
@pytest.mark.parametrize("invalid,pattern", [
    ({"MoDuLe": "unsafe"}, "不允许可执行"),
    ({1: "invalid"}, "mapping key 必须是字符串"),
    ({"value": object()}, "不支持类型"),
])
def test_repeated_fields_and_large_key_sets_keep_nested_rejections(field_count, invalid, pattern):
    raw = {f"field_{index}": index for index in range(field_count)}
    raw["rows"] = [{"value": 1}, invalid]
    with pytest.raises(OperatorContractError, match=pattern):
        _node(raw)
