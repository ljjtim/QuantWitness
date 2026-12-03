"""Worker只接收声明的策略参数，完整历史规则保留在执行侧。"""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from research_pipeline.domain.strategy_declaration import project_strategy_worker_parameters
from research_pipeline.platform.errors import StrategyProtocolError
from research_pipeline.extensions import ParameterSpec, ParameterType


def spec(*names):
    return SimpleNamespace(parameters=tuple(ParameterSpec(name, ParameterType.JSON) for name in names))


@pytest.fixture
def parameters():
    return {
        "instruments": ["600000.XSHG"],
        "unused": "只供核心使用",
        "minute_scope": {"contract_version": "minute-scope-input-v1", "name": "market",
                         "calendar_hash": "a" * 64, "rules_hash": "b" * 64},
        "rule_bundle": {"rules": [{"revision": 2, "available_at": "2024-01-09T00:00:00+08:00"}]},
        "strategy_rules": [{"revision": 2, "available_at": "2024-01-09T00:00:00+08:00"}],
        "source_rule_bundle_hash": "b" * 64,
        "strategy_worker_projection": {"parameters": ["instruments", "minute_scope"]},
    }


def test_projection_delivers_only_selected_parameters(parameters):
    original = deepcopy(parameters)
    projected = project_strategy_worker_parameters(parameters, spec(*parameters))
    assert projected == {name: original[name]
                         for name in ("instruments", "minute_scope", "strategy_worker_projection")}
    assert parameters == original


def test_absent_projection_keeps_non_rule_parameters(parameters):
    del parameters["strategy_worker_projection"]
    projected = project_strategy_worker_parameters(parameters, spec())
    assert projected == {name: parameters[name] for name in ("instruments", "unused", "minute_scope")}


@pytest.mark.parametrize("selection", [
    {"rule_ids": []}, {"rule_ids": ["rule.cn_stock.lot_size.v1"]},
    {"parameters": ["missing"]}, {"parameters": ["instruments", "instruments"]},
    {"parameters": ["rule_bundle"]}, {"parameters": ["strategy_rules"]},
    {"parameters": ["source_rule_bundle_hash"]},
])
def test_invalid_projection_is_rejected(parameters, selection):
    parameters["strategy_worker_projection"].update(selection)
    with pytest.raises(StrategyProtocolError):
        project_strategy_worker_parameters(parameters, spec(*parameters))


def test_projection_requires_declared_json_parameter(parameters):
    with pytest.raises(StrategyProtocolError):
        project_strategy_worker_parameters(parameters, spec("instruments"))
