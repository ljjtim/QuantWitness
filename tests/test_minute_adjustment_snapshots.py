from __future__ import annotations


from datetime import date, datetime, timedelta


from decimal import Decimal


from zoneinfo import ZoneInfo


import pyarrow as pa


import pytest


from research_pipeline.catalog import AdjustmentFactorSnapshot


from research_pipeline.data_plane import QualityGateError, build_adjustment_factor_snapshot, execute_minute_adjustment, rebase_pre_window, require_minute_price_mode


from research_pipeline.domain import CorporateAction


from research_pipeline.research.minute_operators import (
    build_intraday_features,
    build_intraday_labels,
)


TZ = ZoneInfo("Asia/Shanghai")


def _cash_action(
    action_id: str,
    *,
    announcement: datetime,
    record_date: date,
    ex_date: date,
    cash: str,
) -> CorporateAction:
    return CorporateAction(
        action_id,
        1,
        "cash_dividend",
        "a" * 64,
        announcement,
        record_date,
        ex_date,
        ex_date,
        ex_date,
        cash_per_share_microunits=int(Decimal(cash) * Decimal(1_000_000)),
    )


def test_stock_reference_rounding_changes_factor_but_not_research_precision() -> None:
    action = _cash_action(
        "263291:cash",
        announcement=datetime(2023, 6, 8, 9, 15, tzinfo=TZ),
        record_date=date(2023, 6, 13),
        ex_date=date(2023, 6, 14),
        cash="0.285",
    )
    snapshot = build_adjustment_factor_snapshot(
        instrument_id="000001.XSHE",
        asset_class="cn_stock",
        as_of=datetime(2023, 6, 14, 15, 0, tzinfo=TZ),
        applicable_start=datetime(2023, 6, 13, 9, 31, tzinfo=TZ),
        applicable_end=datetime(2023, 6, 15, 0, 0, tzinfo=TZ),
        initial_factor_date=date(2023, 6, 13),
        initial_factor=Decimal("123.909693"),
        source_revision_hash="b" * 64,
        corporate_actions=(action,),
        effective_times={
            date(2023, 6, 14): datetime(2023, 6, 14, 9, 31, tzinfo=TZ)
        },
        previous_closes={date(2023, 6, 14): Decimal("11.77")},
    )

    segment = snapshot.factor_segments[1]
    assert segment.unrounded_ex_reference == "11.485"
    assert segment.ex_reference_price == "11.49"
    assert Decimal(segment.factor) == (
        Decimal("123.909693") * Decimal("11.77") / Decimal("11.49")
    )
    assert Decimal(segment.factor).quantize(Decimal("0.000001")) == Decimal(
        "126.929250"
    )
    assert AdjustmentFactorSnapshot.from_mapping(snapshot.to_dict()) == snapshot


def test_etf_reference_and_future_announcement_are_pit_scoped() -> None:
    historical = _cash_action(
        "93731:cash",
        announcement=datetime(2023, 1, 10, 9, 15, tzinfo=TZ),
        record_date=date(2023, 1, 13),
        ex_date=date(2023, 1, 16),
        cash="0.064",
    )
    snapshot = build_adjustment_factor_snapshot(
        instrument_id="510300.XSHG",
        asset_class="cn_etf",
        as_of=datetime(2023, 1, 16, 15, 0, tzinfo=TZ),
        applicable_start=datetime(2023, 1, 13, 9, 31, tzinfo=TZ),
        applicable_end=datetime(2023, 1, 17, 0, 0, tzinfo=TZ),
        initial_factor_date=date(2023, 1, 13),
        initial_factor=Decimal("1.164133"),
        source_revision_hash="c" * 64,
        corporate_actions=(historical,),
        effective_times={
            date(2023, 1, 16): datetime(2023, 1, 16, 9, 31, tzinfo=TZ)
        },
        previous_closes={date(2023, 1, 16): Decimal("4.144")},
    )
    segment = snapshot.factor_segments[1]
    assert segment.unrounded_ex_reference == "4.080"
    assert segment.ex_reference_price == "4.080"
    assert Decimal(segment.factor).quantize(Decimal("0.000001")) == Decimal(
        "1.182394"
    )

    future = _cash_action(
        "105192:cash",
        announcement=datetime(2024, 1, 12, 9, 15, tzinfo=TZ),
        record_date=date(2024, 1, 17),
        ex_date=date(2024, 1, 18),
        cash="0.069",
    )
    early = build_adjustment_factor_snapshot(
        instrument_id="510300.XSHG",
        asset_class="cn_etf",
        as_of=datetime(2024, 1, 5, 15, 0, tzinfo=TZ),
        applicable_start=datetime(2024, 1, 2, 9, 31, tzinfo=TZ),
        applicable_end=datetime(2024, 1, 6, 0, 0, tzinfo=TZ),
        initial_factor_date=date(2023, 12, 29),
        initial_factor=Decimal("1.182394"),
        source_revision_hash="d" * 64,
        corporate_actions=(future,),
        effective_times={
            date(2024, 1, 18): datetime(2024, 1, 18, 9, 31, tzinfo=TZ)
        },
        previous_closes={date(2024, 1, 18): Decimal("3.3")},
    )
    assert early.included_action_hashes == ()
    assert tuple(item.factor for item in early.factor_segments) == ("1.182394",)


def test_post_stream_keeps_precision_money_and_batch_bound() -> None:
    action = _cash_action(
        "263291:cash",
        announcement=datetime(2023, 6, 8, 9, 15, tzinfo=TZ),
        record_date=date(2023, 6, 13),
        ex_date=date(2023, 6, 14),
        cash="0.285",
    )
    snapshot = build_adjustment_factor_snapshot(
        instrument_id="000001.XSHE",
        asset_class="cn_stock",
        as_of=datetime(2023, 6, 14, 15, 0, tzinfo=TZ),
        applicable_start=datetime(2023, 6, 13, 9, 31, tzinfo=TZ),
        applicable_end=datetime(2023, 6, 15, 0, 0, tzinfo=TZ),
        initial_factor_date=date(2023, 6, 13),
        initial_factor=Decimal("123.909693"),
        source_revision_hash="e" * 64,
        corporate_actions=(action,),
        effective_times={
            date(2023, 6, 14): datetime(2023, 6, 14, 9, 31, tzinfo=TZ)
        },
        previous_closes={date(2023, 6, 14): Decimal("11.77")},
    )
    schema = pa.schema([
        ("code", pa.string()),
        ("dt", pa.timestamp("us")),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("money", pa.float64()),
        ("avg", pa.float64()),
    ])
    batch = pa.RecordBatch.from_pylist([{
        "code": "000001.XSHE",
        "dt": datetime(2023, 6, 14, 9, 31),
        "open": 11.49,
        "high": 11.51,
        "low": 11.47,
        "close": 11.5001,
        "volume": 1001.0,
        "money": 11500.1,
        "avg": 11.48888,
    }], schema=schema)

    class Source:
        source_identity = "f" * 64

        def __iter__(self):
            yield batch

    stream = execute_minute_adjustment(
        Source(),
        snapshots={"000001.XSHE": snapshot},
        included_actions={"000001.XSHE": (action,)},
        mode="post",
    )
    output = next(stream).to_pylist()[0]
    assert output["money"] == 11500.1
    assert output["close"] != round(output["close"], 2)
    assert output["volume"] != round(output["volume"])
    with pytest.raises(StopIteration):
        next(stream)
    assert stream.manifest.output_rows == 1
    assert stream.manifest.output_batches == 1


def test_pre_windows_rebase_each_feature_decision_and_label_available_time() -> None:
    late = _cash_action(
        "late:cash",
        announcement=datetime(2024, 1, 4, 9, 15, tzinfo=TZ),
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        cash="1",
    )
    snapshot = build_adjustment_factor_snapshot(
        instrument_id="000001.XSHE",
        asset_class="cn_stock",
        as_of=datetime(2024, 1, 4, 15, 0, tzinfo=TZ),
        applicable_start=datetime(2024, 1, 2, 9, 31, tzinfo=TZ),
        applicable_end=datetime(2024, 1, 5, 0, 0, tzinfo=TZ),
        initial_factor_date=date(2023, 12, 29),
        initial_factor=Decimal("1"),
        source_revision_hash="1" * 64,
        corporate_actions=(late,),
        effective_times={
            date(2024, 1, 3): datetime(2024, 1, 3, 9, 31, tzinfo=TZ)
        },
        previous_closes={date(2024, 1, 3): Decimal("10")},
    )
    assert snapshot.included_action_hashes == ()
    source_hash = "2" * 64

    def row(observed: datetime, session_id: str, close: float) -> dict[str, object]:
            return {
                "instrument": "000001.XSHE",
                "bar_start": observed - timedelta(minutes=1),
                "bar_end": observed,
            "available_time": observed,
            "session_id": session_id,
            "close": close,
            "open": close,
            "high": close,
            "low": close,
            "avg": close,
            "volume": 100.0,
            "money": close * 100,
            "factor": 1.0,
            "adjustment_ratio": 1.0,
            "adjustment_mode": "post",
            "factor_snapshot_hash": snapshot.snapshot_identity_hash,
            "completed": True,
            "quality_status": "pass",
                "source_snapshot_hash": source_hash,
                "source_partition_id": "fixture-partition",
            }

    rows = (
        row(datetime(2024, 1, 2, 15, 0, tzinfo=TZ), "2024-01-02", 10.0),
        row(datetime(2024, 1, 3, 9, 31, tzinfo=TZ), "2024-01-03", 9.0),
        row(datetime(2024, 1, 4, 9, 31, tzinfo=TZ), "2024-01-04", 9.2),
    )

    def rebaser(window, selection_at):
        return rebase_pre_window(
            window,
            snapshot=snapshot,
            candidate_actions=(late,),
            effective_times={
                date(2024, 1, 3): datetime(2024, 1, 3, 9, 31, tzinfo=TZ)
            },
            previous_closes={date(2024, 1, 3): Decimal("10")},
            selection_at=selection_at,
        )

    features = build_intraday_features(
        rows,
        decision_time=datetime(2024, 1, 4, 15, 0, tzinfo=TZ),
        feature_ids=("lagged_return",),
        lookback_bars=2,
        warmup_bars=2,
        gap_policy="reset",
        cross_session=True,
        adjustment_mode="pre",
        asset_class="cn_stock",
        interval_minutes=1,
        pre_window_rebaser=rebaser,
    )
    labels = build_intraday_labels(
        rows,
        entry_event="bar_close",
        exit_event="bar_close",
        horizon_bars=1,
        overlap=True,
        adjustment_mode="pre",
        asset_class="cn_stock",
        interval_minutes=1,
        pre_window_rebaser=rebaser,
    )

    assert [item["adjustment_anchor_factor"] for item in features.rows] == [
        1.0,
        pytest.approx(10 / 9),
    ]
    assert [item["adjustment_anchor_factor"] for item in labels.rows] == [
        1.0,
        pytest.approx(10 / 9),
    ]


def test_simulation_rejects_adjusted_price_payload() -> None:
    assert require_minute_price_mode(
        {"price_mode": "raw"}, consumer="分钟仿真成交", expected_mode="raw"
    ) == "raw"
    with pytest.raises(QualityGateError, match="只接受 raw"):
        require_minute_price_mode(
            {"price_mode": "post"},
            consumer="分钟仿真成交",
            expected_mode="raw",
        )
    with pytest.raises(QualityGateError, match="实际为 None"):
        require_minute_price_mode(
            {}, consumer="分钟仿真成交", expected_mode="raw"
        )
