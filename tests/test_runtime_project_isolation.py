from __future__ import annotations

import pytest

from research_pipeline.runtime import (
    CheckpointPolicy,
    DagSpec,
    ImplementationRegistry,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeRegistryError,
    compile_production_dag,
)
from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
)


HASH_A = "a" * 64
HASH_B = "b" * 64


def test_production_compiler_rejects_fixture_project_provider_and_spoofed_fingerprint() -> None:
    budget = ResourceBudget(1024, 1, 1024, 10)
    retry = RetryPolicy(1, ())

    def dag(implementation_id: str) -> DagSpec:
        node = NodeSpec(
            "panel",
            implementation_id,
            (),
            (("output", "research.shared-panel.v1"),),
            budget,
            retry,
            CheckpointPolicy.REQUIRED,
            PartitionSpec(False),
        )
        return DagSpec("production", (node,), ())

    implementation_id = "data.columnar.materialize.v1"
    assert compile_production_dag(dag(implementation_id)).dag_id
    with pytest.raises(RuntimeRegistryError):
        compile_production_dag(dag("runtime.fixture.identity.v1"))
    # 名称前缀不再代表作用域；未注册的伪项目实现按普通未知实现拒绝。
    with pytest.raises(RuntimeRegistryError):
        compile_production_dag(dag("research.e004.grid.v1"))

    spoofed = ImplementationRegistry()
    for definition in build_mainline_operator_manifest().definitions:
        implementation = definition.implementation_ref
        spoofed.register(
            implementation.implementation_id,
            (
                "spoofed"
                if implementation.implementation_id
                == implementation_id
                else implementation.code_fingerprint
            ),
            (implementation.capability,),
        )
    with pytest.raises(RuntimeRegistryError, match="指纹"):
        compile_production_dag(dag(implementation_id), spoofed)


