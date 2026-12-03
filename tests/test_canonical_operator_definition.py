from __future__ import annotations

import ast
from dataclasses import FrozenInstanceError
import hashlib
from pathlib import Path

import pytest

from research_pipeline.extensions import (
    ExtensionError,
    OperatorDefinition,
    OperatorGraphRecipe,
    OperatorSpec,
    RegisteredOperatorBinding,
    TrustedOperatorRegistry,
    compile_operator_manifest,
)
from observation_package_support import copy_observation_package
from research_pipeline.packages import (
    compile_research_package,
    load_research_package,
)
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.source_identity import canonical_python_source_bytes
from research_pipeline.runtime import RuntimeRegistryError
from research_pipeline.runtime.compiler import build_production_registry
from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
    production_implementation_code_hash,
)
from research_pipeline.runtime.operator_registry import (
    build_mainline_operator_registry,
    compile_operator_graph_dag,
)


ROOT = Path(__file__).resolve().parents[1]


def test_builtin_manifest_caches_computed_implementation_hashes(monkeypatch) -> None:
    from research_pipeline.runtime import operator_definition_factory as factory

    build_mainline_operator_manifest.cache_clear()
    try:
        manifest = build_mainline_operator_manifest()
        assert manifest.definitions

        def unexpected_source_read(**_kwargs):
            pytest.fail("已缓存内建清单不应重复读取算子源码")

        monkeypatch.setattr(factory, "_implementation_code_hash", unexpected_source_read)
        assert build_mainline_operator_manifest() is manifest
    finally:
        build_mainline_operator_manifest.cache_clear()


def test_registered_operators_have_static_source_symbols() -> None:
    from research_pipeline.runtime.operator_definition_factory import _resolve_source_module

    for definition in build_mainline_operator_manifest().definitions:
        for reference in (definition.implementation_ref, definition.runtime_adapter_ref):
            source_path = _resolve_source_module(reference.module_name, reference.symbol_name)
            tree = ast.parse(source_path.read_bytes(), filename=str(source_path))
            definitions = {
                node.name for node in tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            }
            definitions.update(
                target.id
                for node in tree.body
                if isinstance(node, (ast.Assign, ast.AnnAssign))
                for target in (node.targets if isinstance(node, ast.Assign) else (node.target,))
                if isinstance(target, ast.Name)
            )
            assert reference.symbol_name in definitions, source_path


def _source_code_hash(
    *,
    implementation_id: str,
    code_fingerprint: str,
    module_name: str,
    symbol_name: str,
    dependency_modules: tuple[str, ...] = (),
) -> str:
    source_hashes: dict[str, str] = {}
    for dependency in (module_name, *dependency_modules):
        base = (ROOT / "src").joinpath(*dependency.split("."))
        origin = base.with_suffix(".py")
        if not origin.is_file():
            origin = base / "__init__.py"
        source_hashes[dependency] = hashlib.sha256(
            canonical_python_source_bytes(origin.read_bytes())
        ).hexdigest()
    return typed_canonical_hash({
        "implementation_id": implementation_id,
        "fingerprint": code_fingerprint,
        "module": module_name,
        "symbol": symbol_name,
        "source_hashes": dict(sorted(source_hashes.items())),
    })


def test_compiler_and_runtime_derive_the_same_canonical_definitions() -> None:
    manifest = build_mainline_operator_manifest()
    admission = build_mainline_operator_registry()
    runtime = build_production_registry()

    assert len(manifest.definitions) == 20
    with pytest.raises(ExtensionError, match="未注册或版本不匹配"):
        build_mainline_operator_registry().binding(
            "research.event.universe",
            "1.0.0",
        )
    assert {
        "data.catalog.admission",
        "data.columnar.materialize",
        "research.model.split-manifest",
        "research.model.fit",
        "research.model.import",
        "research.model.predict",
        "research.model.fold-metrics",
        "research.model.selection",
        "research.model.locked-holdout",
        "data.minute.scan",
        "research.bars.minute_resample",
        "data.minute.adjustment_snapshot",
        "data.minute.adjustment_snapshot_import",
        "research.bars.minute_adjust",
        "research.observation.minute-bars",
        "research.features.intraday",
        "research.labels.intraday",
        "research.signals.intraday",
        "research.targets.intraday",
        "research.statistics.minute",
    } == {item.name for item in manifest.definitions}
    assert {
        (item.operator_id, item.operator_version): item.spec_hash
        for item in admission.operator_specs
    } == {
        (item.name, item.version): item.operator_spec.spec_hash
        for item in manifest.definitions
    }
    for definition in manifest.definitions:
        implementation = definition.implementation_ref
        binding = admission.binding(definition.name, definition.version)
        descriptor = runtime.require(implementation.implementation_id)
        assert binding.implementation_id == implementation.implementation_id
        assert binding.code_hash == implementation.code_hash
        assert descriptor.code_fingerprint == implementation.code_fingerprint
        assert descriptor.capabilities == (implementation.capability,)
        assert production_implementation_code_hash(implementation.implementation_id) == implementation.code_hash
        with pytest.raises(FrozenInstanceError):
            definition.cache_profile_ref = "changed"  # type: ignore[misc]


def test_frozen_source_identity_matches_current_source() -> None:
    for definition in build_mainline_operator_manifest().definitions:
        implementation = definition.implementation_ref
        assert implementation.code_hash == _source_code_hash(
            implementation_id=implementation.implementation_id,
            code_fingerprint=implementation.code_fingerprint,
            module_name=implementation.module_name,
            symbol_name=implementation.symbol_name,
            dependency_modules=implementation.dependency_modules,
        )
        adapter = definition.runtime_adapter_ref
        assert adapter.code_hash == _source_code_hash(
            implementation_id=adapter.adapter_id,
            code_fingerprint="operator-runtime-adapter-v1",
            module_name=adapter.module_name,
            symbol_name=adapter.symbol_name,
            dependency_modules=adapter.dependency_modules,
        )


def test_duplicate_definition_and_unknown_implementation_fail_closed() -> None:
    definition = build_mainline_operator_manifest().definitions[0]
    with pytest.raises(ExtensionError, match="名称和版本重复"):
        compile_operator_manifest((definition, definition))
    specification = definition.operator_spec
    second_specification = OperatorSpec.build(
        operator_id="data.catalog.admission_alias",
        operator_version=specification.operator_version,
        input_ports=specification.input_ports,
        output_ports=specification.output_ports,
        parameters=specification.parameters,
        strategy_roles=specification.strategy_roles,
        resource_profile=specification.resource_profile,
        determinism_mode=specification.determinism_mode,
        seed_policy=specification.seed_policy,
        code_hash=specification.code_hash,
        pit_capabilities=specification.pit_capabilities,
    )
    duplicate_implementation = OperatorDefinition.build(
        operator_spec=second_specification,
        implementation_ref=definition.implementation_ref,
        runtime_adapter_ref=definition.runtime_adapter_ref,
        cache_profile_ref=definition.cache_profile_ref,
        cache_compatibility_mode=definition.cache_compatibility_mode,
        resource_hint_ref=definition.resource_hint_ref,
    )
    with pytest.raises(ExtensionError, match="implementation_id 重复"):
        compile_operator_manifest((definition, duplicate_implementation))
    with pytest.raises(ExtensionError, match="implementation 未注册"):
        build_mainline_operator_manifest().require_implementation("research.unknown.v1")
    with pytest.raises(RuntimeRegistryError, match="未知正式 implementation"):
        production_implementation_code_hash("research.unknown.v1")


def test_plan_rejects_unbound_implementation_and_schema_mismatch(tmp_path) -> None:
    package = load_research_package(
        copy_observation_package(tmp_path / "package")
    )
    canonical = build_mainline_operator_registry()
    bindings = []
    for operator in canonical.operator_specs:
        implementation_id = canonical.binding(
            operator.operator_id,
            operator.operator_version,
        ).implementation_id
        bindings.append(
            RegisteredOperatorBinding(
                operator.operator_id,
                operator.operator_version,
                operator.code_hash,
                object(),
                "research.unknown.v1" if operator.operator_id == "data.columnar.materialize" else implementation_id,
            )
        )
    unbound = TrustedOperatorRegistry(
        operators=canonical.operator_specs,
        strategies=canonical.strategy_specs,
        bindings=tuple(bindings),
    )
    unbound_plan = compile_research_package(package, admission=unbound)
    with pytest.raises(ValueError, match="implementation 未绑定或漂移"):
        compile_operator_graph_dag(unbound_plan, unbound)

    plan = compile_research_package(package, admission=canonical)
    recipe_payload = plan.recipe.payload()
    recipe_payload["nodes"].append({
        "node_id": "snapshot", "operator_id": "data.minute.adjustment_snapshot",
        "operator_version": "1.0.0", "parameters": {
            "factor_request_id": "daily_bar", "corporate_action_request_id": "actions",
            "instrument_id": "000001.XSHE", "asset_class": "cn_stock",
            "as_of": "2024-01-08T15:01:00+08:00",
            "applicable_start": "2024-01-02T09:31:00+08:00",
            "applicable_end": "2024-01-05T15:01:00+08:00",
            "availability_policy_ref": "available.stock.corporate_action.v1",
        }, "strategies": [],
        "inputs": [{"input_port": "data", "source_node_id": "data_plane",
            "source_output_port": "missing"}],
    })
    with pytest.raises(ExtensionError, match="未知来源端口"):
        canonical.admit(OperatorGraphRecipe.from_dict(recipe_payload))


def test_old_parallel_operator_maps_are_removed() -> None:
    runtime_root = ROOT / "src/research_pipeline/runtime"
    registry_source = (runtime_root / "operator_registry.py").read_text(encoding="utf-8")
    compiler_source = (runtime_root / "compiler.py").read_text(encoding="utf-8")
    assert "OPERATOR_IMPLEMENTATIONS" not in registry_source
    assert "_PRODUCTION_IMPLEMENTATIONS" not in compiler_source
