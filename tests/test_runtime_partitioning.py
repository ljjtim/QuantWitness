from __future__ import annotations

from research_pipeline.runtime import stable_partition_keys, stable_partition_merge


def test_partition_order_and_merge_do_not_depend_on_completion_order() -> None:
    values = {"p2": {"value": 2}, "p1": {"value": 1}, "p10": {"value": 10}}
    assert stable_partition_keys(values) == ("p1", "p10", "p2")
    assert stable_partition_merge(values) == (
        ("p1", {"value": 1}), ("p10", {"value": 10}), ("p2", {"value": 2})
    )
