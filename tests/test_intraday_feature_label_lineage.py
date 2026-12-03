from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from research_pipeline.extensions import (
    OperatorContractError,
    ExtensionError,
    InputBinding,
    OperatorGraphRecipe,
    OperatorNodeRecipe,
)
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.operator_graph import (
    _validate_operator_graph_special_contracts,
)
from research_pipeline.research.minute_operators import (
    IntradayFeatureStream,
    MinuteOperatorArtifact,
    MinuteOperatorError,
    build_intraday_features,
    build_intraday_labels,
    build_intraday_signals,
)
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry


NOW = datetime(2026, 7, 17, 10, 0, tzinfo=timezone.utc)


def _node(
    node_id: str,
    operator_id: str,
    *,
    inputs: tuple[InputBinding, ...] = (),
    parameters: dict[str, object],
) -> OperatorNodeRecipe:
    return OperatorNodeRecipe(node_id, operator_id, "1.0.0", inputs, parameters, ())


def _feature_parameters() -> dict[str, object]:
    return {
        "feature_ids": ["lagged_return", "rolling_volatility"],
        "lookback_bars": 3,
        "warmup_bars": 3,
        "gap_policy": "fail",
        "cross_session": False,
        "adjustment_mode": "none",
        "asset_class": "cn_stock",
        "interval_minutes": 1,
        "availability_policy_ref": "pit.completed-bar.v1",
    }


def _label_parameters() -> dict[str, object]:
    return {
        "entry_event": "bar_close",
        "exit_event": "bar_close",
        "horizon_bars": 2,
        "overlap": True,
        "adjustment_mode": "none",
        "asset_class": "cn_stock",
        "interval_minutes": 1,
        "availability_policy_ref": "pit.label-horizon.v1",
    }


@pytest.mark.parametrize("interval", [5, 15, 30, 60, 120])
def test_features_and_labels_reject_derived_minute_intervals(interval):
    for builder, parameters in (
        (build_intraday_features, _feature_parameters()),
        (build_intraday_labels, _label_parameters()),
    ):
        parameters["interval_minutes"] = interval
        if builder is build_intraday_features:
            parameters["feature_ids"] = tuple(parameters["feature_ids"])
            parameters["decision_time"] = NOW
        with pytest.raises(MinuteOperatorError, match="周期不受支持|horizon 或资产类别无效"):
            builder([], **parameters)


def _row(offset: int, *, completed: bool = True, available_offset: int | None = None) -> dict[str, object]:
    bar_end = NOW + timedelta(minutes=offset)
    return {
        "instrument": "000001.XSHE",
        "bar_start": bar_end - timedelta(minutes=1),
        "bar_end": bar_end,
        "available_time": NOW + timedelta(minutes=offset if available_offset is None else available_offset),
        "session_id": "cn-stock-20260717-am",
        "completed": completed,
        "quality_status": "pass",
        "source_snapshot_hash": "a" * 64,
        "source_partition_id": "2026-07-17",
        "open": 10.0 + offset,
        "close": 10.5 + offset,
        "volume": 100.0 + offset,
        "avg": 10.25 + offset,
    }


def test_label_to_feature_or_signal_edge_is_rejected() -> None:
    label = _node("label", "research.labels.intraday", parameters=_label_parameters())
    feature = _node(
        "feature",
        "research.features.intraday",
        inputs=(InputBinding("bars", "label", "labels"),),
        parameters=_feature_parameters(),
    )
    recipe = OperatorGraphRecipe.build(graph_id="minute_label_leak", nodes=(feature, label))

    with pytest.raises(ResearchPackageError, match="label 不得成为"):
        _validate_operator_graph_special_contracts(recipe)
    with pytest.raises(ExtensionError, match="artifact type 不闭合"):
        build_mainline_operator_registry().admit(recipe)


def test_completed_bar_availability_is_enforced() -> None:
    with pytest.raises(MinuteOperatorError, match="已完成"):
        build_intraday_features(
            (_row(-2), _row(-1), _row(0, completed=False)),
            decision_time=NOW,
            feature_ids=("lagged_return",), lookback_bars=2, warmup_bars=2,
            gap_policy="fail", cross_session=False, adjustment_mode="none",
            asset_class="cn_stock", interval_minutes=1,
        )


def test_minute_formal_time_inputs_fail_closed_when_source_facts_are_missing() -> None:
    missing_partition = dict(_row(-1))
    missing_partition.pop("source_partition_id")
    with pytest.raises(MinuteOperatorError, match="source_partition_id"):
        build_intraday_features(
            (missing_partition, _row(0)),
            decision_time=NOW,
            feature_ids=("lagged_return",),
            lookback_bars=2,
            warmup_bars=2,
            gap_policy="fail",
            cross_session=False,
            adjustment_mode="none",
            asset_class="cn_stock",
            interval_minutes=1,
        )

    missing_bar_start = dict(_row(0))
    missing_bar_start.pop("bar_start")
    with pytest.raises(MinuteOperatorError, match="bar_start"):
        build_intraday_labels(
            (_row(-1), missing_bar_start, _row(1)),
            entry_event="next_bar_open",
            exit_event="bar_close",
            horizon_bars=1,
            overlap=True,
            adjustment_mode="none",
            asset_class="cn_stock",
            interval_minutes=1,
        )

    with pytest.raises(MinuteOperatorError, match="尚不可见"):
        build_intraday_features(
            (_row(-2), _row(-1, available_offset=1)),
            decision_time=NOW,
            feature_ids=("lagged_return",), lookback_bars=2, warmup_bars=2,
            gap_policy="fail", cross_session=False, adjustment_mode="none",
            asset_class="cn_stock", interval_minutes=1,
        )


def test_feature_label_signal_lineage_and_order_are_deterministic() -> None:
    rows = tuple(_row(offset) for offset in (-4, -3, -2, -1, 0))
    kwargs = dict(
        decision_time=NOW,
        feature_ids=("lagged_return", "rolling_volatility", "volume_ratio", "vwap_close_deviation"),
        lookback_bars=3, warmup_bars=3, gap_policy="fail", cross_session=False,
        adjustment_mode="none", asset_class="cn_stock", interval_minutes=1,
    )
    serial = build_intraday_features(rows, **kwargs)
    reordered = build_intraday_features(tuple(reversed(rows)), **kwargs)

    assert serial.content_hash == reordered.content_hash
    assert serial.rows[-1]["bar_end"] <= serial.rows[-1]["decision_time"]
    assert tuple(item["decision_time"] for item in serial.rows) == tuple(
        item["available_time"] for item in serial.rows
    )
    assert all(item["decision_time"] < NOW for item in serial.rows[:-1])
    assert set(serial.rows[-1]) >= {
        "instrument",
        "bar_end",
        "available_time",
        "decision_time",
        "max_source_observation_time",
        "max_source_available_time",
        "source_partition_ids",
        "source_snapshot_hash",
    }

    labels = build_intraday_labels(
        rows, entry_event="bar_close", exit_event="bar_close", horizon_bars=2,
        overlap=True, adjustment_mode="none", asset_class="cn_stock",
        interval_minutes=1,
    )
    assert labels.manifest["label_overlap"] == {"enabled": True, "horizon_bars": 2}
    assert all(item["available_time"] == item["label_end"] for item in labels.rows)
    assert all(
        item["decision_time"] < item["first_actual_observation_time"]
        <= item["last_actual_observation_time"] <= item["available_time"]
        for item in labels.rows
    )

    signal = build_intraday_signals(
        serial, feature_id="lagged_return", rule="greater_than", threshold=0.0
    )
    assert signal.artifact_type == "research.minute-signals.v1"
    with pytest.raises(MinuteOperatorError, match="禁止消费 label"):
        build_intraday_signals(
            MinuteOperatorArtifact("research.minute-labels.v1", (), {}),
            feature_id="lagged_return", rule="greater_than", threshold=0.0,
        )


def test_unknown_feature_and_arbitrary_executable_fields_fail_during_plan() -> None:
    parameters = _feature_parameters()
    parameters["feature_ids"] = ["rsi"]
    recipe = OperatorGraphRecipe.build(
        graph_id="unknown_feature",
        nodes=(_node("feature", "research.features.intraday", parameters=parameters),),
    )
    with pytest.raises(ResearchPackageError, match="白名单"):
        _validate_operator_graph_special_contracts(recipe)

    with pytest.raises(OperatorContractError, match="不允许可执行内容"):
        _node(
            "feature", "research.features.intraday",
            parameters={**_feature_parameters(), "python": "evil.py"},
        )


def test_next_bar_open_and_session_gap_semantics_are_explicit() -> None:
    rows = tuple(_row(offset) for offset in (-3, -2, -1, 0))
    labels = build_intraday_labels(
        rows, entry_event="next_bar_open", exit_event="bar_close", horizon_bars=1,
        overlap=True, adjustment_mode="none", asset_class="cn_stock",
        interval_minutes=1,
    )
    first = labels.rows[0]
    assert first["decision_time"] == rows[0]["bar_end"]
    assert first["label_start"] == rows[1]["bar_start"]
    assert first["label_end"] == rows[2]["bar_end"]

    with_gap = [dict(_row(-3)), dict(_row(-1)), dict(_row(0))]
    with pytest.raises(MinuteOperatorError, match="窗口存在缺口"):
        build_intraday_features(
            with_gap, decision_time=NOW, feature_ids=("lagged_return",),
            lookback_bars=2, warmup_bars=2, gap_policy="fail", cross_session=False,
            adjustment_mode="none", asset_class="cn_stock", interval_minutes=1,
        )
    reset = build_intraday_features(
        with_gap, decision_time=NOW, feature_ids=("lagged_return",),
        lookback_bars=2, warmup_bars=2, gap_policy="reset", cross_session=False,
        adjustment_mode="none", asset_class="cn_stock", interval_minutes=1,
    )
    assert len(reset.rows) == 1


def test_feature_stream_discards_closed_session_windows() -> None:
    stream = IntradayFeatureStream(
        decision_time=NOW,
        feature_ids=("lagged_return",),
        lookback_bars=2,
        warmup_bars=2,
        gap_policy="fail",
        cross_session=False,
        adjustment_mode="none",
        asset_class="cn_stock",
        interval_minutes=1,
    )
    start = datetime(2026, 1, 1, 9, 31, tzinfo=timezone.utc)
    for session_index in range(120):
        session = start + timedelta(days=session_index)
        for minute in range(2):
            row = dict(_row(-1))
            bar_end = session + timedelta(minutes=minute)
            row.update({
                "bar_start": bar_end - timedelta(minutes=1),
                "bar_end": bar_end,
                "available_time": bar_end,
                "session_id": session.date().isoformat(),
                "source_partition_id": session.date().isoformat(),
            })
            stream.consume(row)

    assert len(stream.history) == 1
    assert tuple(stream.history) == (("000001.XSHE", "2026-04-30"),)


def test_feature_stream_rejects_time_reversal_across_sessions() -> None:
    stream = IntradayFeatureStream(
        decision_time=NOW,
        feature_ids=("lagged_return",),
        lookback_bars=2,
        warmup_bars=2,
        gap_policy="fail",
        cross_session=False,
        adjustment_mode="none",
        asset_class="cn_stock",
        interval_minutes=1,
    )
    latest = dict(_row(-1))
    latest["session_id"] = "latest"
    stream.consume(latest)
    earlier = dict(_row(-2))
    earlier["session_id"] = "earlier"

    with pytest.raises(MinuteOperatorError, match="严格递增"):
        stream.consume(earlier)
