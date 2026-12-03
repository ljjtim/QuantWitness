"""节点身份只接受当前局部投影，并绑定实际消费的请求。"""
from types import SimpleNamespace

import pytest

from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.operator_contracts import OperatorNodeRecipe
from research_pipeline.runtime.operator_registry import (
    NODE_IDENTITY_PROJECTION_CURRENT,
    _node_configuration_hash,
)


@pytest.mark.parametrize("projection", ["plan-global-v1", "node-local-v2", "node-local-v3", "node-local-v4"])
def test_node_configuration_rejects_retired_projection(projection):
    with pytest.raises(ValueError, match="身份投影版本不受支持"):
        _node_configuration_hash(
            SimpleNamespace(), OperatorNodeRecipe("sample", "research.sample", "1.0.0", (), {}, ()),
            identity_projection=projection,
        )


def test_node_configuration_uses_current_consumed_request_identity():
    assert NODE_IDENTITY_PROJECTION_CURRENT == "node-local-v5"
    consumed = {"dataset": "prices", "as_of": "2026-10-26"}
    sibling = {"dataset": "volume", "as_of": "2026-10-26"}
    plan = SimpleNamespace(
        request_ids=("prices", "volume"),
        queries=(SimpleNamespace(to_dict=lambda: consumed),
                 SimpleNamespace(to_dict=lambda: sibling)),
        root_seed=7,
        fixed_clock="2026-10-27T00:00:00+08:00",
    )
    node = OperatorNodeRecipe("features", "research.features", "1.0.0", (), {"request_id": "prices"}, ())
    expected = typed_canonical_hash({
        "identity_projection": NODE_IDENTITY_PROJECTION_CURRENT,
        "node_content_hash": node.content_hash,
        "root_seed": plan.root_seed,
        "fixed_clock": plan.fixed_clock,
        "requests": [{"request_id": "prices", "query": consumed}],
    })
    assert _node_configuration_hash(plan, node) == expected
    sibling["as_of"] = "2026-10-27"
    assert _node_configuration_hash(plan, node) == expected
    consumed["as_of"] = "2026-10-27"
    assert _node_configuration_hash(plan, node) != expected
