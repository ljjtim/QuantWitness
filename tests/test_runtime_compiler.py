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
    build_production_registry,
    compile_production_dag,
)


def _dag(implementation_id: str = "data.columnar.materialize.v1") -> DagSpec:
    return DagSpec(
        "production",
        (
            NodeSpec(
                "panel",
                implementation_id,
                (),
                (("output", "research.shared-panel.v1"),),
                ResourceBudget(1024, 1, 1024, 10),
                RetryPolicy(1, ()),
                CheckpointPolicy.REQUIRED,
                PartitionSpec(False),
            ),
        ),
        (),
    )


def test_production_compiler_accepts_only_canonical_registry() -> None:
    registry = build_production_registry()

    compiled = compile_production_dag(_dag(), registry)
    assert compiled.topological_order() == ("panel",)
    assert registry.providers_for("data.columnar.materialize.v1")


def test_production_compiler_rejects_missing_implementation() -> None:
    with pytest.raises(RuntimeRegistryError, match="未注册"):
        compile_production_dag(_dag(), ImplementationRegistry())


def test_production_compiler_rejects_non_pure_node() -> None:
    node = _dag().nodes[0]
    invalid = NodeSpec(
        node.node_id,
        node.implementation_id,
        node.input_types,
        node.output_types,
        node.resource_budget,
        node.retry_policy,
        node.checkpoint_policy,
        node.partition,
        pure=False,
    )

    with pytest.raises(RuntimeRegistryError, match="纯函数"):
        compile_production_dag(DagSpec("invalid", (invalid,), ()))
