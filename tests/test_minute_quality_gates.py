from __future__ import annotations

from datetime import date, datetime

import pytest

from research_pipeline.catalog import AdjustmentFactorSegment, AdjustmentFactorSnapshot
from research_pipeline.data_plane import (
    AdjustmentRelationSample,
    QualityGateError,
    audit_adjustment_gate,
)
from research_pipeline.domain import CorporateAction
from research_pipeline.platform import typed_canonical_hash


def test_adjustment_gate_rejects_future_corporate_action() -> None:
    segment = AdjustmentFactorSegment(
        "2024-01-02T00:00:00+08:00",
        "2024-01-03T00:00:00+08:00",
        "2",
        "2024-01-02T00:00:00+08:00",
        "1",
    )
    snapshot = AdjustmentFactorSnapshot(
        "1" * 64,
        "2024-01-02T15:00:00+08:00",
        "2024-01-02T15:00:00+08:00",
        "2024-01-02T15:00:00+08:00",
        "2024-01-02T00:00:00+08:00",
        "2024-01-03T00:00:00+08:00",
        "2" * 64,
        "000001.XSHE",
        "cn_stock",
        "2023-12-29",
        "2",
        (segment,),
        (),
    )
    future = CorporateAction(
        "future-action",
        1,
        "cash_dividend",
        "3" * 64,
        datetime.fromisoformat("2024-01-03T09:00:00+08:00"),
        date(2024, 1, 3),
        date(2024, 1, 3),
        date(2024, 1, 3),
        date(2024, 1, 3),
        cash_per_share_units=1,
    )
    with pytest.raises(QualityGateError, match="研究时钟之后"):
        audit_adjustment_gate(
            source_adjustment_mode="pre",
            snapshot=snapshot,
            included_actions=(future,),
            corporate_action_snapshot_hash=typed_canonical_hash([future.to_dict()]),
        )

    unsupported = audit_adjustment_gate(
        source_adjustment_mode="pre",
        snapshot=None,
    )
    assert unsupported.status == "unsupported"
    assert unsupported.reason == "pit_adjustment_factor_snapshot_missing"

    with pytest.raises(QualityGateError, match="快照摘要不一致"):
        audit_adjustment_gate(
            source_adjustment_mode="pre",
            snapshot=snapshot,
            corporate_action_snapshot_hash="f" * 64,
        )

    valid = audit_adjustment_gate(
        source_adjustment_mode="pre",
        snapshot=snapshot,
        corporate_action_snapshot_hash=typed_canonical_hash([]),
        relation_samples=(
            AdjustmentRelationSample(
                "000001.XSHE",
                datetime.fromisoformat("2024-01-02T09:31:00+08:00"),
                10.0,
                5.0,
                20.0,
                2.0,
                4.0,
            ),
        ),
    )
    assert valid.status == "pass"
    assert valid.checked_relation_count == 1

    with pytest.raises(QualityGateError, match="关系不一致"):
        audit_adjustment_gate(
            source_adjustment_mode="pre",
            snapshot=snapshot,
            corporate_action_snapshot_hash=typed_canonical_hash([]),
            relation_samples=(
                AdjustmentRelationSample(
                    "000001.XSHE",
                    datetime.fromisoformat("2024-01-02T09:31:00+08:00"),
                    10.0,
                    6.0,
                    20.0,
                    2.0,
                    4.0,
                ),
            ),
        )
