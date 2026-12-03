from __future__ import annotations

from types import SimpleNamespace

import pytest

from research_pipeline.application.research_run import _runtime_resource_capacity
from research_pipeline.extensions import compile_operator_manifest
from research_pipeline.runtime import ResourceBudget
from research_pipeline.runtime.errors import RuntimeAdmissionError
from research_pipeline.runtime.execution_service import _effective_resource_budget
from research_pipeline.runtime.operator_families import (
    build_daily_model_operator_definitions,
    build_data_event_daily_operator_definitions,
    build_minute_operator_definitions,
)
from research_pipeline.runtime.operator_registry_builder import build_operator_registry_from_manifest
from research_pipeline.runtime.scheduler import ResourceCapacity


GIB = 1024**3
MIB = 1024**2


@pytest.fixture(scope="module")
def registry():
    definitions = (
        *build_data_event_daily_operator_definitions(),
        *build_minute_operator_definitions(),
        *build_daily_model_operator_definitions(),
    )
    return build_operator_registry_from_manifest(compile_operator_manifest(definitions))


@pytest.mark.parametrize("operator_id,memory_gib,temp_mib,wall_seconds", [
    ("data.catalog.admission", 1, 64, 300),
    ("data.minute.adjustment_snapshot", 2, 512, 600),
    ("research.observation.minute-bars", 1, 256, 300),
])
def test_builtin_defaults_keep_declared_memory_and_wall(registry, operator_id, memory_gib, temp_mib, wall_seconds):
    profile = dict(registry.require_operator(operator_id, "1.0.0").resource_profile)
    profile.pop("process_slots")
    budget = ResourceBudget(**profile)
    assert budget == ResourceBudget(memory_gib * GIB, 1, temp_mib * MIB, wall_seconds)


def test_existing_larger_and_one_gib_profiles_are_preserved(registry):
    expected_gib = {
        "data.columnar.materialize": 8,
        "data.minute.scan": 2,
        "research.bars.minute_resample": 2,
        "research.bars.minute_adjust": 2,
        "research.features.intraday": 4,
        "research.labels.intraday": 4,
        "research.signals.intraday": 2,
        "research.targets.intraday": 1,
        "research.statistics.minute": 4,
        "research.model.split-manifest": 16,
        "research.model.fit": 8,
        "research.model.predict": 4,
        "research.model.fold-metrics": 2,
        "research.model.selection": 4,
        "research.model.locked-holdout": 16,
    }
    actual = {spec.operator_id: spec.resource_profile["memory_bytes"]
              for spec in registry.operator_specs}
    assert all(value >= GIB for value in actual.values())
    assert {name: actual[name] for name in expected_gib} == {
        name: multiplier * GIB for name, multiplier in expected_gib.items()
    }


@pytest.mark.parametrize("memory_mib", [256, 512])
def test_explicit_smaller_node_and_cli_budgets_are_not_raised(memory_mib):
    budget = ResourceBudget(memory_mib * MIB, 1, 0, 60)
    capacity = _runtime_resource_capacity(SimpleNamespace(
        resource_memory_bytes=memory_mib * MIB,
        resource_cpu_slots=1,
        resource_scratch_bytes=0,
    ))
    assert capacity.memory_bytes == memory_mib * MIB
    assert _effective_resource_budget(budget, capacity=None) is budget
    assert _effective_resource_budget(budget, capacity=capacity) is budget
    assert _effective_resource_budget(
        budget, capacity=ResourceCapacity(GIB, 1, 0, 1),
    ) is budget


def test_one_gib_default_still_rejects_insufficient_run_capacity(registry):
    profile = dict(registry.require_operator("data.catalog.admission", "1.0.0").resource_profile)
    profile.pop("process_slots")
    budget = ResourceBudget(**profile)
    capacity = ResourceCapacity(512 * MIB, 1, budget.temp_bytes, 1)
    with pytest.raises(RuntimeAdmissionError, match="节点声明预算超过运行总容量"):
        _effective_resource_budget(budget, capacity=capacity)


def test_capacity_failure_reports_all_dimensions_and_reaches_cli(capsys):
    import json
    from research_pipeline.cli.result import execute_guarded

    budget = ResourceBudget(8 * GIB, 4, 32 * GIB, 60)
    capacity = ResourceCapacity(4 * GIB, 2, GIB, 1)

    def execute(_):
        return _effective_resource_budget(budget, capacity=capacity, node_id="input")

    with pytest.raises(RuntimeAdmissionError) as caught:
        execute(None)
    expected = {"node_id": "input", "exceeded": {
        "memory_bytes": {"requested": 8 * GIB, "capacity": 4 * GIB},
        "cpu_slots": {"requested": 4, "capacity": 2},
        "temp_bytes": {"requested": 32 * GIB, "capacity": GIB},
    }}
    assert caught.value.failure_payload == expected
    assert "node_id=input" in str(caught.value)
    assert "requested=4, capacity=2" in str(caught.value)
    assert execute_guarded(SimpleNamespace(json=True, command="run"), execute) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_code"] == "runtime_resource_admission"
    assert payload["data"] == expected
    assert budget == ResourceBudget(8 * GIB, 4, 32 * GIB, 60)
