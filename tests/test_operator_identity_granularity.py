"""真实算子身份与 checkpoint 的局部兼容性，不执行研究或访问数据库。"""

from datetime import datetime, timezone

import pytest

from research_pipeline.runtime import (
    AuditEnvironmentManifest, CheckpointPolicy, CheckpointStore, DeterminismContext,
    NodeSpec, PartitionSpec, ResourceBudget, RetryPolicy, RuntimeIntegrityError,
)
from research_pipeline.runtime.execution_service import RuntimeExecutionService
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.operator_runtime import RuntimeNodeOutputs, RuntimeNodeValue
from research_pipeline.runtime import operator_definitions
from research_pipeline.runtime import operator_definition_factory as factory
from research_pipeline.runtime import operator_promotion


_IMPLEMENTATIONS = (
    "research.model.fit.v2",
    "research.model.predict.v2",
    "research.features.intraday.v1",
)
_CLOCK = datetime(2026, 9, 7, tzinfo=timezone.utc)
_CONTEXT = DeterminismContext(7, _CLOCK)


def _state(*, wheel, implementations=_IMPLEMENTATIONS, upstream_content=b"input"):
    manifest = operator_definitions.build_mainline_operator_manifest()
    registry = build_mainline_operator_registry()
    audit = AuditEnvironmentManifest.capture(
        build_artifact_digest=wheel * 64, build_manifest_digest=manifest.manifest_hash,
        dependency_distribution_digests={"numpy": "f" * 64},
    )
    service = RuntimeExecutionService(audit_environment=audit, numerical_backend_names=("numpy",))
    states = {}
    for index, implementation_id in enumerate(implementations):
        definition = service._definitions[implementation_id]
        spec = definition.operator_spec
        resource_profile = dict(spec.resource_profile)
        resource_profile.pop("process_slots")
        node = NodeSpec(
            f"node-{index}", implementation_id,
            tuple((port.port, port.artifact_type) for port in spec.input_ports),
            tuple((port.port, port.artifact_type) for port in spec.output_ports),
            ResourceBudget(**resource_profile), RetryPolicy(1, ()),
            CheckpointPolicy.REQUIRED, PartitionSpec(False),
        )
        inputs = tuple(RuntimeNodeValue.inline(
            name=port.port, artifact_type=port.artifact_type,
            content=upstream_content if index == 1 and port.port == "splits" else b"stable-input",
        ).artifact_ref for port in spec.input_ports)
        identity, expectation = service._identity(node, inputs, _CONTEXT)
        states[implementation_id] = (identity, expectation, node)
    return audit, registry.registry_hash, states


def _commit(store, audit, states):
    for identity, expectation, node in states.values():
        outputs = RuntimeNodeOutputs({port: RuntimeNodeValue.inline(
            name=port, artifact_type=kind, content=b"stable-output",
        ) for port, kind in node.output_types})
        store.commit_bytes(
            expectation=expectation, attempt_id=node.node_id,
            content=outputs.checkpoint_bytes(), outputs=outputs.artifact_refs,
            audit_environment_digest=audit.manifest_digest,
            execution_identity_digest=identity.identity_digest,
            root_seed=7, fixed_clock=_CLOCK.isoformat(),
        )


def _simulate_source_change(tmp_path, monkeypatch, module):
    original = factory._resolve_source_module
    path = tmp_path / "changed-source.py"
    path.write_bytes(
        original(module, "identity-test").read_bytes() + "\n# 已核对的源码版本\n".encode("utf-8")
    )
    monkeypatch.setattr(factory, "_resolve_source_module", lambda name, label:
                        path if name == module else original(name, label))


def _refresh_source_manifest(monkeypatch):
    monkeypatch.setattr(
        operator_promotion,
        "validate_mainline_operator_promotions",
        lambda _manifest: None,
    )
    operator_definitions.build_mainline_operator_manifest.cache_clear()


def _assert_compatibility(store, before, after, changed):
    for implementation_id, (identity, expectation, _node) in after.items():
        old_identity = before[implementation_id][0]
        if implementation_id in changed:
            assert identity.node_execution_id != old_identity.node_execution_id
            with pytest.raises(RuntimeIntegrityError, match="committed marker"):
                store.verify(expectation)
        else:
            assert identity.node_execution_id == old_identity.node_execution_id
            assert store.verify(expectation).node_execution_id == identity.node_execution_id


@pytest.fixture(autouse=True)
def _fresh_manifest():
    operator_definitions.build_mainline_operator_manifest.cache_clear()
    yield
    operator_definitions.build_mainline_operator_manifest.cache_clear()


def test_local_adapter_change_updates_audit_identity_for_true_dependents(tmp_path, monkeypatch):
    audit, _, before = _state(wheel="a")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _simulate_source_change(tmp_path, monkeypatch, "research_pipeline.runtime.adapters.model")
    _refresh_source_manifest(monkeypatch)
    new_audit, _, after = _state(wheel="b")
    assert new_audit.manifest_digest != audit.manifest_digest
    assert new_audit.build_manifest_digest != audit.build_manifest_digest
    changed = {
        key for key, (identity, _, _) in after.items()
        if identity.audit_implementation_digest != before[key][0].audit_implementation_digest
    }
    assert changed == set(_IMPLEMENTATIONS[:2])
    _assert_compatibility(store, before, after, set())


def test_shared_rule_version_change_invalidates_semantic_cache(tmp_path, monkeypatch):
    from research_pipeline.runtime import execution_service

    audit, _, before = _state(wheel="a")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    monkeypatch.setattr(execution_service, "FRAMEWORK_SEMANTIC_VERSION", "测试规则版本")
    _, _, after = _state(wheel="b")
    _assert_compatibility(store, before, after, set(_IMPLEMENTATIONS))


def test_unrelated_module_change_keeps_checkpoint_compatible(tmp_path, monkeypatch):
    audit, _, before = _state(wheel="a")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _simulate_source_change(tmp_path, monkeypatch, "research_pipeline.runtime.adapters.minute_data")
    _refresh_source_manifest(monkeypatch)
    _, _, after = _state(wheel="b")
    _assert_compatibility(store, before, after, set())


def test_byte_exact_keeps_whole_build_compatibility_contract(tmp_path, monkeypatch):
    monkeypatch.setenv("QUANTWITNESS_FROZEN_CACHE_AUDIT", "1")
    implementations = ("data.catalog.admission.v1", *_IMPLEMENTATIONS)
    audit, _, before = _state(wheel="a", implementations=implementations)
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _, _, after = _state(wheel="b", implementations=implementations)
    _assert_compatibility(store, before, after, set(implementations))


def test_changed_upstream_content_invalidates_only_actual_consumer(tmp_path):
    audit, _, before = _state(wheel="a", upstream_content=b"before")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _, _, after = _state(wheel="a", upstream_content=b"after")
    _assert_compatibility(store, before, after, {_IMPLEMENTATIONS[1]})


@pytest.mark.parametrize("implementation", [*_IMPLEMENTATIONS[:1], "research.model.locked-holdout.v2"])
def test_production_recheck_reads_declared_shared_adapter_dependency(tmp_path, monkeypatch, implementation):
    manifest = operator_definitions.build_mainline_operator_manifest()
    reference = next(item.runtime_adapter_ref for item in manifest.definitions
                     if item.implementation_ref.implementation_id == implementation)
    module = "research_pipeline.runtime.adapters.common"
    assert module in reference.dependency_modules
    _simulate_source_change(tmp_path, monkeypatch, module)
    # 故意保留准入时 manifest：真正执行前必须重读共同依赖，不能命中旧摘要。
    assert operator_definitions.production_runtime_adapter_code_hash(reference.adapter_id) != reference.code_hash
    with pytest.raises(RuntimeIntegrityError, match="适配器|adapter"):
        _state(wheel="a", implementations=(implementation,))


def _simulate_real_code_change(tmp_path, monkeypatch, module, statement: bytes):
    original = factory._resolve_source_module
    path = tmp_path / f"changed-{module.rsplit('.', 1)[-1]}.py"
    path.write_bytes(original(module, "identity-test").read_bytes() + b"\n" + statement + b"\n")
    monkeypatch.setattr(
        factory,
        "_resolve_source_module",
        lambda name, label: path if name == module else original(name, label),
    )


def test_semantic_comment_change_in_fit_kernel_keeps_cache_valid(tmp_path, monkeypatch):
    audit, _, before = _state(wheel="a")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _simulate_source_change(tmp_path, monkeypatch, "research_pipeline.runtime.model_fit_execution")
    _refresh_source_manifest(monkeypatch)
    _, _, after = _state(wheel="b")
    _assert_compatibility(store, before, after, set())


def test_real_code_change_in_fit_kernel_invalidates_only_model_fit(tmp_path, monkeypatch):
    audit, _, before = _state(wheel="a")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _simulate_real_code_change(
        tmp_path, monkeypatch, "research_pipeline.runtime.model_fit_execution",
        b"_FIT_KERNEL_SEMANTIC_VERSION = 2",
    )
    _refresh_source_manifest(monkeypatch)
    _, _, after = _state(wheel="b")
    _assert_compatibility(store, before, after, {"research.model.fit.v2"})


def test_real_code_change_in_walk_forward_invalidates_predict_but_not_fit(tmp_path, monkeypatch):
    audit, _, before = _state(wheel="a")
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _simulate_real_code_change(
        tmp_path, monkeypatch, "research_pipeline.runtime.walk_forward_model_execution",
        b"_PREDICT_SEMANTIC_VERSION = 2",
    )
    _refresh_source_manifest(monkeypatch)
    _, _, after = _state(wheel="b")
    _assert_compatibility(store, before, after, {"research.model.predict.v2"})


def test_locked_holdout_remains_byte_exact_on_comment_change(tmp_path, monkeypatch):
    implementations = ("research.model.locked-holdout.v2",)
    audit, _, before = _state(wheel="a", implementations=implementations)
    store = CheckpointStore(tmp_path)
    _commit(store, audit, before)
    _simulate_source_change(
        tmp_path, monkeypatch, "research_pipeline.runtime.walk_forward_model_execution",
    )
    _refresh_source_manifest(monkeypatch)
    _, _, after = _state(wheel="b", implementations=implementations)
    _assert_compatibility(store, before, after, set(implementations))
