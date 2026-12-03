"""显式源码闭包只受相关文件影响，源码变化仍拒绝旧检查点。"""
from __future__ import annotations

import ast
import hashlib
from dataclasses import replace
from pathlib import Path
import re
from types import SimpleNamespace

import pytest

from research_pipeline.runtime import ArtifactRef, CheckpointExpectation, CheckpointStore, RuntimeIntegrityError
from research_pipeline.runtime import operator_definition_factory as factory
from research_pipeline.runtime import operator_definitions


def _checkpoint(root, digest):
    expectation = CheckpointExpectation(
        "a" * 64, (), "runtime.fixture.identity.v1", digest, "b" * 64, "c" * 64,
    )
    store = CheckpointStore(root)
    store.commit_bytes(
        expectation=expectation, attempt_id="scope", content=b"result",
        outputs={
            "result": ArtifactRef(
                "result",
                "runtime.fixture.v1",
                expectation.node_execution_id,
                hashlib.sha256(b"result").hexdigest(),
            ),
        },
        audit_environment_digest="d" * 64, execution_identity_digest="e" * 64,
        root_seed=7, fixed_clock="2026-10-17T00:00:00+00:00",
    )
    return store, expectation


@pytest.mark.parametrize("changed_module", [
    "research_pipeline.runtime.adapters.minute_research",
    "research_pipeline.research.minute_operators",
])
def test_runtime_recomputes_declared_closure_and_rejects_changed_files(tmp_path, monkeypatch, changed_module):
    implementation = "research.features.intraday.v1"
    implementation_modules = ("research_pipeline.research.minute_operators",)
    original = factory._runtime_adapter_ref(implementation, implementation_modules)
    modules = (original.module_name, *original.dependency_modules)
    paths = {}
    for index, module in enumerate(modules):
        target = tmp_path / f"source-{index}.py"
        target.write_bytes(factory._resolve_source_module(module, implementation).read_bytes())
        paths[module] = target
    monkeypatch.setattr(factory, "_resolve_source_module", lambda module, _label: paths[module])
    frozen = factory._runtime_adapter_ref(implementation, implementation_modules)
    assert frozen == original
    manifest = SimpleNamespace(definitions=(SimpleNamespace(runtime_adapter_ref=frozen),))
    monkeypatch.setattr(operator_definitions, "build_mainline_operator_manifest", lambda: manifest)
    store, expectation = _checkpoint(tmp_path / "run", frozen.code_hash)

    unrelated = tmp_path / "unrelated-model.py"
    unrelated.write_text("MODEL_VERSION = 1\n", encoding="utf-8")
    assert operator_definitions.production_runtime_adapter_code_hash(frozen.adapter_id) == frozen.code_hash
    unrelated.write_text("MODEL_VERSION = 2\n", encoding="utf-8")
    assert operator_definitions.production_runtime_adapter_code_hash(frozen.adapter_id) == frozen.code_hash
    assert store.verify(expectation).implementation_digest == frozen.code_hash

    path = paths[changed_module]
    path.write_bytes(path.read_bytes() + b"\nSCOPE_DEPENDENCY_VERSION = 2\n")
    changed = operator_definitions.production_runtime_adapter_code_hash(frozen.adapter_id)
    assert changed != frozen.code_hash
    assert frozen.code_hash == original.code_hash
    with pytest.raises(RuntimeIntegrityError, match="当前预期"):
        store.verify(replace(expectation, implementation_digest=changed))


def test_explicit_dynamic_dependency_remains_in_identity(tmp_path, monkeypatch):
    sources = {
        "research_pipeline.fixture.entry": (
            b"import importlib\ndef execute(name):\n"
            b"    return importlib.import_module(name).VALUE\n"
        ),
        "research_pipeline.fixture.dynamic": b"VALUE = 1\n",
    }
    paths = {}
    for index, (module, source) in enumerate(sources.items()):
        path = tmp_path / f"dynamic-{index}.py"
        path.write_bytes(source)
        paths[module] = path
    monkeypatch.setattr(factory, "_resolve_source_module", lambda module, _label: paths[module])

    def digest():
        return factory._implementation_code_hash(
            implementation_id="fixture.dynamic.v1", code_fingerprint="fixture-v1",
            module_name="research_pipeline.fixture.entry", symbol_name="execute",
            dependency_modules=("research_pipeline.fixture.dynamic",),
        )

    before = digest()
    store, expectation = _checkpoint(tmp_path / "run", before)
    paths["research_pipeline.fixture.dynamic"].write_bytes(b"VALUE = 2\n")
    after = digest()
    assert before != after
    with pytest.raises(RuntimeIntegrityError, match="当前预期"):
        store.verify(replace(expectation, implementation_digest=after))


def _project_path_literals(source):
    project_path = re.compile(r"(?:^|[/\\])work[0-9]{6}[-\w]*(?:[/\\]|$)")
    return [
        node.value for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        and project_path.search(node.value)
    ]


def test_framework_tests_do_not_load_workspace_project_paths():
    root = Path(__file__).parent
    violations = {
        path.relative_to(root).as_posix(): values
        for path in root.rglob("*.py")
        if (values := _project_path_literals(path.read_text(encoding="utf-8-sig")))
    }
    assert violations == {}


def test_project_path_guard_catches_the_reverse_loading_form():
    project = "work" + "261008-smallcap-index"
    source = f'path = root / "{project}/scripts/admission.py"'
    assert _project_path_literals(source) == [project + "/scripts/admission.py"]
    assert _project_path_literals('path = root / "examples/admission.py"') == []




@pytest.mark.parametrize("changed_module", [
    "research_pipeline.data_plane.snapshots",
    "research_pipeline.data_plane.snapshot_layout",
])
def test_snapshot_layout_changes_reject_materialization_checkpoint(tmp_path, monkeypatch, changed_module):
    from research_pipeline.runtime.operator_families.data_event_daily import (
        build_data_event_daily_operator_definitions,
    )

    def materialization():
        return next(item for item in build_data_event_daily_operator_definitions()
                    if item.name == "data.columnar.materialize")

    original = materialization()
    frozen = original.runtime_adapter_ref
    assert changed_module in original.implementation_ref.dependency_modules
    assert changed_module in frozen.dependency_modules
    original_resolver = factory._resolve_source_module
    source = tmp_path / "layout_source.py"
    source.write_bytes(original_resolver(changed_module, "layout").read_bytes())
    monkeypatch.setattr(factory, "_resolve_source_module", lambda name, label:
                        source if name == changed_module else original_resolver(name, label))
    manifest = SimpleNamespace(definitions=(original,))
    monkeypatch.setattr(operator_definitions, "build_mainline_operator_manifest", lambda: manifest)
    store, expectation = _checkpoint(tmp_path / "checkpoint", frozen.code_hash)
    assert operator_definitions.production_runtime_adapter_code_hash(frozen.adapter_id) == frozen.code_hash
    source.write_bytes(source.read_bytes() + b"\nLAYOUT_IMPLEMENTATION_VERSION = 2\n")
    changed = materialization()
    assert changed.implementation_ref.code_hash != original.implementation_ref.code_hash
    current_digest = operator_definitions.production_runtime_adapter_code_hash(frozen.adapter_id)
    assert current_digest == changed.runtime_adapter_ref.code_hash != frozen.code_hash
    with pytest.raises(RuntimeIntegrityError, match="当前预期"):
        store.verify(replace(expectation, implementation_digest=current_digest))


@pytest.mark.parametrize("changed_module", [
    "research_pipeline.runtime.model_fit_parallel",
    "research_pipeline.research.validation.search_manifest",
])
def test_model_parallel_code_is_bound_to_checkpoint_identity(tmp_path, monkeypatch, changed_module):
    from research_pipeline.runtime.operator_families.daily_model import build_daily_model_operator_definitions

    definition = next(item for item in build_daily_model_operator_definitions()
                      if item.operator_spec.operator_id == "research.model.fit")
    reference = definition.runtime_adapter_ref
    assert changed_module in reference.dependency_modules
    modules = (reference.module_name, *reference.dependency_modules)
    paths = {}
    for index, module in enumerate(modules):
        path = tmp_path / f"model-{index}.py"
        path.write_bytes(factory._resolve_source_module(module, reference.adapter_id).read_bytes())
        paths[module] = path
    monkeypatch.setattr(factory, "_resolve_source_module", lambda module, _label: paths[module])
    monkeypatch.setattr(operator_definitions, "build_mainline_operator_manifest",
                        lambda: SimpleNamespace(definitions=(definition,)))
    store, expectation = _checkpoint(tmp_path / "checkpoint", reference.code_hash)
    assert operator_definitions.production_runtime_adapter_code_hash(reference.adapter_id) == reference.code_hash
    paths[changed_module].write_bytes(paths[changed_module].read_bytes() + b"\nPARALLEL_CONTRACT_VERSION = 2\n")
    changed = operator_definitions.production_runtime_adapter_code_hash(reference.adapter_id)
    assert changed != reference.code_hash
    with pytest.raises(RuntimeIntegrityError, match="当前预期"):
        store.verify(replace(expectation, implementation_digest=changed))
