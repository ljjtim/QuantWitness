from __future__ import annotations

import pytest

from research_pipeline.runtime import (
    CheckpointPolicy,
    DagSpec,
    Edge,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeGraphError,
)


def _node(node_id: str, inputs=(), outputs=()) -> NodeSpec:
    return NodeSpec(
        node_id=node_id,
        implementation_id=f"runtime.fixture.{node_id}.v1",
        input_types=inputs,
        output_types=outputs,
        resource_budget=ResourceBudget(1024, 1, 1024, 10),
        retry_policy=RetryPolicy(1, ()),
        checkpoint_policy=CheckpointPolicy.REQUIRED,
        partition=PartitionSpec(False),
    )


def test_dag_round_trip_and_stable_topology() -> None:
    dag = DagSpec(
        "fixture",
        (
            _node("a", outputs=(("out", "x"),)),
            _node("b", inputs=(("in", "x"),), outputs=(("out", "y"),)),
        ),
        (Edge("a", "out", "b", "in", "x"),),
    )
    assert DagSpec.from_dict(dag.to_dict()) == dag
    assert dag.topological_order() == ("a", "b")


@pytest.mark.parametrize("kind", ["cycle", "type", "dangling", "duplicate"])
def test_dag_rejects_invalid_graphs(kind: str) -> None:
    a = _node("a", inputs=(("in", "x"),), outputs=(("out", "x"),))
    b = _node("b", inputs=(("in", "y"),), outputs=(("out", "y"),))
    if kind == "cycle":
        edges = (Edge("a", "out", "b", "in", "x"), Edge("b", "out", "a", "in", "x"))
    elif kind == "type":
        edges = (Edge("a", "out", "b", "in", "x"),)
    elif kind == "dangling":
        edges = (Edge("missing", "out", "b", "in", "y"),)
    else:
        b = _node("a", outputs=(("out", "y"),))
        edges = ()
    with pytest.raises(RuntimeGraphError):
        DagSpec("bad", (a, b), edges)
