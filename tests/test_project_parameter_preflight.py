from __future__ import annotations

from pathlib import Path

import pytest

from research_pipeline.extensions import (
    ExtensionError,
    OperatorGraphRecipe,
    OperatorNodeRecipe,
    OperatorSpec,
    ParameterSpec,
    ParameterType,
    PortSpec,
    build_admitted_operator_registry,
    compile_project_operator_bundle,
    project_source_hash,
)
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry


pytestmark = pytest.mark.integration


def _registry(tmp_path: Path, preflight_body: str, projection=None):
    source = tmp_path / "source"
    source.mkdir()
    (source / "operator.py").write_text(
        "def run(context, inputs, output_root):\n"
        "    return ()\n\n"
        "def preflight(context):\n"
        f"{preflight_body}",
        encoding="utf-8",
    )
    specification = OperatorSpec.build(
        operator_id="project.fixture.preflight",
        operator_version="1.0.0",
        input_ports=(),
        output_ports=(PortSpec("result", "project.fixture-result.v1"),),
        parameters=(
            ParameterSpec("nested", ParameterType.JSON, True, ()),
            ParameterSpec("unused", ParameterType.JSON, False, ()),
        ),
        strategy_roles=(),
        resource_profile={
            "memory_bytes": 64 * 1024 * 1024,
            "cpu_slots": 1,
            "temp_bytes": 1,
            "wall_seconds": 30,
        },
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    bundle = compile_project_operator_bundle(
        source_root=source,
        output_root=tmp_path / "bundles",
        project_id="fixture-project",
        operator_spec=specification,
        entry_module="operator",
        entry_function="run",
        parameter_preflight_module="operator",
        parameter_preflight_function="preflight",
        parameter_preflight_parameters=projection,
        dependency_lock={},
        registered_operator_specs=build_mainline_operator_registry().operator_specs,
        project_artifact_types=("project.fixture-result.v1",),
    )
    return build_admitted_operator_registry(
        (bundle,),
        builtin_registry=build_mainline_operator_registry(),
    )


def _recipe() -> OperatorGraphRecipe:
    return OperatorGraphRecipe.build(
        graph_id="parameter_preflight_fixture",
        nodes=(
            OperatorNodeRecipe(
                "analysis",
                "project.fixture.preflight",
                "1.0.0",
                (),
                {"nested": {"value": 1, "values": [1, 2]}},
                (),
            ),
        ),
    )


def test_parameter_preflight_receives_frozen_mapping(tmp_path: Path) -> None:
    registry = _registry(
        tmp_path,
        "    from collections.abc import Mapping\n"
        "    assert isinstance(context.parameters['nested'], Mapping)\n"
        "    assert isinstance(context.parameters['nested']['values'], tuple)\n",
    )
    registry.preflight_parameters(
        _recipe(),
        fixed_clock="2026-09-28T00:00:00+08:00",
        root_seed=1,
    )


def test_parameter_preflight_rejects_worker_that_requires_mutable_dict(
    tmp_path: Path,
) -> None:
    registry = _registry(
        tmp_path,
        "    if not isinstance(context.parameters['nested'], dict):\n"
        "        raise TypeError('nested must be dict')\n",
    )
    with pytest.raises(ExtensionError, match="nested must be dict"):
        registry.preflight_parameters(
            _recipe(),
            fixed_clock="2026-09-28T00:00:00+08:00",
            root_seed=1,
        )


def test_parameter_preflight_must_return_none(tmp_path: Path) -> None:
    registry = _registry(tmp_path, "    return {'status': 'ok'}\n")
    with pytest.raises(ExtensionError, match="project_parameter_preflight_return_invalid"):
        registry.preflight_parameters(
            _recipe(),
            fixed_clock="2026-09-28T00:00:00+08:00",
            root_seed=1,
        )


def test_preflight_projects_only_declared_parameters_before_serialization(tmp_path):
    from dataclasses import replace
    registry = _registry(tmp_path, "    assert set(context.parameters) == {'nested'}\n", ("nested",))
    recipe = _recipe()
    node = replace(recipe.nodes[0], parameters={**recipe.nodes[0].parameters, "unused": {"rows": list(range(10000))}})
    registry.preflight_parameters(OperatorGraphRecipe.build(graph_id=recipe.graph_id, nodes=(node,)),
        fixed_clock="2026-09-28T00:00:00+08:00", root_seed=1)
    manifest = next(iter(registry._project_tokens_by_implementation.values())).manifest
    assert manifest.parameter_preflight_parameters == ("nested",)
    assert manifest.payload()["parameter_preflight"]["parameters"] == ["nested"]


@pytest.mark.parametrize("projection", [("missing",), ("nested", "nested"), (), "nested"])
def test_preflight_rejects_unknown_duplicate_or_invalid_projection(tmp_path, projection):
    with pytest.raises(ExtensionError, match="参数预检"):
        _registry(tmp_path, "    pass\n", projection)
