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
    RuntimeProjection,
    RuntimeStateError,
    plan_rerun_from,
    plan_resume,
    plan_retry_node,
)


def _dag() -> DagSpec:
    budget = ResourceBudget(1024, 1, 1024, 10)
    retry = RetryPolicy(2, ("worker_crash",))
    def node(name: str, ins=(), outs=()):
        return NodeSpec(name, f"runtime.fixture.{name}.v1", ins, outs, budget, retry, CheckpointPolicy.REQUIRED, PartitionSpec(False))
    return DagSpec("fixture", (
        node("a", outs=(("out", "x"),)),
        node("b", (("in", "x"),), (("out", "y"),)),
        node("c", (("in", "y"),), (("out", "z"),)),
    ), (Edge("a", "out", "b", "in", "x"), Edge("b", "out", "c", "in", "y")))


def test_resume_reuses_only_verified_success_and_invalidates_descendants() -> None:
    projection = RuntimeProjection(run_id="r1", run_status="paused", node_statuses={"a": "succeeded", "b": "retryable_failed", "c": "pending"})
    plan = plan_resume(_dag(), "r1", projection, verified_nodes=frozenset({"a"}), invalid_nodes=frozenset())
    assert plan.reuse_nodes == ("a",)
    assert plan.recompute_nodes == ("b", "c")
    invalid = plan_resume(_dag(), "r1", projection, verified_nodes=frozenset({"a"}), invalid_nodes=frozenset({"a"}))
    assert invalid.recompute_nodes == ("a", "b", "c")


def test_retry_requires_paused_retryable_and_policy_allowlist() -> None:
    projection = RuntimeProjection(run_id="r1", run_status="paused", node_statuses={"b": "retryable_failed"})
    plan = plan_retry_node(_dag(), "r1", projection, "b", attempts_used=1, retry_policy=RetryPolicy(2, ("worker_crash",)), error_code="worker_crash")
    assert plan.recompute_nodes == ("b", "c")
    with pytest.raises(RuntimeStateError):
        plan_retry_node(_dag(), "r1", projection, "b", attempts_used=2, retry_policy=RetryPolicy(2, ("worker_crash",)), error_code="worker_crash")
    with pytest.raises(RuntimeStateError):
        plan_retry_node(_dag(), "r1", projection, "b", attempts_used=1, retry_policy=RetryPolicy(2, ("worker_crash",)), error_code="user_code_error")


def test_rerun_from_creates_child_lineage_and_forces_subtree() -> None:
    projection = RuntimeProjection(run_id="r1", run_status="failed", node_statuses={"a": "succeeded", "b": "exhausted", "c": "blocked"})
    plan = plan_rerun_from(_dag(), "r2", "r1", projection, "b", verified_nodes=frozenset({"a"}))
    assert plan.parent_run_id == "r1"
    assert plan.run_id == "r2"
    assert plan.reuse_nodes == ("a",)
    assert plan.force_recompute_nodes == ("b", "c")
