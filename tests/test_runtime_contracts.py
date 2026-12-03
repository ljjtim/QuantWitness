from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import datetime, timezone

import pytest

from research_pipeline.runtime import (
    CheckpointPolicy,
    DeterminismContext,
    NodeSpec,
    PartitionSpec,
    ResourceBudget,
    RetryPolicy,
    RuntimeContractError,
)


def _node() -> NodeSpec:
    return NodeSpec(
        node_id="prepare",
        implementation_id="runtime.fixture.identity.v1",
        input_types=(),
        output_types=(("result", "runtime.fixture.v1"),),
        resource_budget=ResourceBudget(64 * 1024 * 1024, 1, 16 * 1024 * 1024, 30),
        retry_policy=RetryPolicy(2, ("worker_crash",)),
        checkpoint_policy=CheckpointPolicy.REQUIRED,
        partition=PartitionSpec(False),
    )


def test_runtime_contract_round_trip_and_frozen() -> None:
    node = _node()
    assert NodeSpec.from_dict(node.to_dict()) == node
    with pytest.raises(FrozenInstanceError):
        node.node_id = "changed"  # type: ignore[misc]


def test_runtime_contract_rejects_unknown_or_unsafe_fields() -> None:
    payload = _node().to_dict()
    payload["callable"] = "some.module:run"
    with pytest.raises(RuntimeContractError, match="未知字段"):
        NodeSpec.from_dict(payload)
    payload = _node().to_dict()
    payload["implementation_id"] = "some.module:run"
    with pytest.raises(RuntimeContractError, match="implementation_id"):
        NodeSpec.from_dict(payload)
    payload = _node().to_dict()
    payload["cacheable"] = "false"
    with pytest.raises(RuntimeContractError, match="布尔"):
        NodeSpec.from_dict(payload)


def test_determinism_context_requires_fixed_aware_clock() -> None:
    context = DeterminismContext(7, datetime(2026, 7, 13, tzinfo=timezone.utc))
    assert DeterminismContext.from_dict(context.to_dict()) == context
    with pytest.raises(RuntimeContractError, match="时区"):
        DeterminismContext(7, datetime(2026, 7, 13))
