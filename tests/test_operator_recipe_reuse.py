"""已冻结算子参数复用与recipe单次身份计算合同。"""
from types import MappingProxyType

import pytest

import research_pipeline.platform.operator_contracts as contracts
from research_pipeline.platform import typed_canonical_hash


def _node(parameters=None):
    return contracts.OperatorNodeRecipe(
        "node", "project.example", "1.0.0", (),
        {"config": {"values": [True, 1, 1.0, -0.0, None, "中文"]}} if parameters is None else parameters,
        (),
    )


def test_recipe_build_computes_one_identity_and_constructor_rechecks(monkeypatch):
    node = _node()
    expected = typed_canonical_hash({
        "identity_projection": "immutable-node-content-v1",
        "graph_id": "graph", "nodes": [{"node_id": node.node_id, "content_hash": node.content_hash}],
        "contract_version": contracts.OPERATOR_GRAPH_RECIPE_VERSION,
    })
    calls = []
    original = contracts.typed_canonical_hash

    def counted(payload):
        calls.append(1)
        return original(payload)

    monkeypatch.setattr(contracts, "typed_canonical_hash", counted)
    recipe = contracts.OperatorGraphRecipe.build(graph_id="graph", nodes=(node,))
    assert recipe.recipe_hash == expected
    assert len(calls) == 1
    assert contracts.OperatorGraphRecipe("graph", (node,), expected) == recipe
    with pytest.raises(contracts.OperatorContractError, match="hash 不一致"):
        contracts.OperatorGraphRecipe("graph", (node,), "0" * 64)


@pytest.mark.parametrize("case", ["empty", "duplicate", "invalid_id"])
def test_recipe_factory_keeps_structure_validation(case):
    nodes = () if case == "empty" else (_node(), _node()) if case == "duplicate" else (_node(),)
    with pytest.raises(contracts.OperatorContractError):
        contracts.OperatorGraphRecipe.build(graph_id="bad id" if case == "invalid_id" else "graph", nodes=nodes)


def test_frozen_node_schema_validation_keeps_isolation_and_rejections(monkeypatch):
    original = {"config": {"values": [1]}}
    node = _node(original)
    original["config"]["values"].append(2)
    specs = (contracts.ParameterSpec("config", contracts.ParameterType.JSON),)

    def redundant_freeze(*args):
        raise AssertionError("已冻结节点不应再次复制完整参数")

    monkeypatch.setattr(contracts, "_freeze_json", redundant_freeze)
    values = node.validate_parameters(specs)
    assert values["config"]["values"] == (1,)
    with pytest.raises(TypeError):
        values["config"]["values"] = (2,)
    with pytest.raises(contracts.OperatorContractError, match="参数不匹配"):
        node.validate_parameters(())
    with pytest.raises(contracts.OperatorContractError, match="参数不匹配"):
        node.validate_parameters((*specs, contracts.ParameterSpec("required", contracts.ParameterType.INTEGER)))
    with pytest.raises(contracts.OperatorContractError, match="类型无效"):
        node.validate_parameters((contracts.ParameterSpec("config", contracts.ParameterType.INTEGER),))


def test_public_validation_does_not_trust_external_mapping_proxy():
    backing = {"config": {"values": [1]}}
    specs = (contracts.ParameterSpec("config", contracts.ParameterType.JSON),)
    values = contracts.validate_parameters(MappingProxyType(backing), specs, "parameters")
    backing["config"]["values"].append(2)
    assert values["config"]["values"] == (1,)
    with pytest.raises(contracts.OperatorContractError, match="不允许可执行"):
        _node({"config": {"module": "unsafe"}})
