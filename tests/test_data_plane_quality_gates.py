from __future__ import annotations

from datetime import date

import pyarrow as pa
import pytest

from research_pipeline.data_plane import (
    QualityGateError,
    QueryEstimate,
    gate_policy_hash,
    preflight_estimate,
    validate_publish_manifest,
    validate_table,
)

from test_data_plane_provider_contract import _plan


def _table(dates=None, codes=None, closes=None):
    dates = dates or [date(2025, 1, 2), date(2025, 1, 3)]
    size = len(dates)
    if codes is not None and len(codes) == 1 and size > 1:
        codes = codes * size
    if closes is not None and len(closes) == 1 and size > 1:
        closes = closes * size
    return pa.table(
        {
            "fld_equity_daily_date": dates,
            "fld_equity_daily_code": codes or ["000001.XSHE"] * size,
            "fld_equity_daily_close": closes or [10.0 + index for index in range(size)],
        }
    )


def test_quality_gate_accepts_valid_daily_data():
    plan = _plan()
    validate_table(plan, _table())


@pytest.mark.parametrize(
    "table, message",
    [
        (_table(dates=[date(2025, 1, 11)]), "PIT 时间越界"),
        (_table(codes=["999999.XSHE"]), "Universe 越界"),
        (_table(dates=[date(2025, 1, 3), date(2025, 1, 2)]), "乱序"),
        (_table(dates=[date(2025, 1, 2), date(2025, 1, 2)]), "重复"),
    ],
)
def test_quality_gate_rejects_temporal_universe_and_key_failures(table, message):
    with pytest.raises(QualityGateError, match=message):
        validate_table(_plan(), table)


def test_preflight_estimate_is_conservative_and_runtime_is_hard_limit():
    plan = _plan(max_rows=1)
    preflight_estimate(plan, QueryEstimate(1, 100, "parquet_metadata", "high"))
    with pytest.raises(QualityGateError, match="估算行数"):
        preflight_estimate(plan, QueryEstimate(2, 100, "explain", "medium"))
    with pytest.raises(QualityGateError, match="运行时预算"):
        validate_table(plan, _table())


def test_publish_must_keep_current_gate_policy():
    plan = _plan()
    logical_id = "logical-v1"
    manifest = {
        "admitted_plan_hash": plan.plan_hash,
        "logical_snapshot_id": logical_id,
        "gate_policy_hash": gate_policy_hash(plan),
    }
    validate_publish_manifest(plan, manifest, logical_snapshot_id=logical_id)
    with pytest.raises(QualityGateError, match="gate policy"):
        validate_publish_manifest(plan, {**manifest, "gate_policy_hash": "old"},
                                  logical_snapshot_id=logical_id)
