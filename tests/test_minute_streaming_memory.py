from __future__ import annotations

from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

from tests.resource_measurement import measured_rss_bytes as _measured_rss_bytes
from research_pipeline.platform import canonical_json
from research_pipeline.research.minute_operators import (
    IntradayFeatureStream,
    IntradayLabelStream,
    build_intraday_signal_row,
    build_intraday_target_row,
)
from research_pipeline.research.statistics import (
    MinuteLabelReturn,
    MinuteStatisticsProfile,
    stream_minute_statistics_artifact,
)
from research_pipeline.runtime.adapters.minute_io import _minute_feature_schema, _minute_label_schema, _minute_signal_schema, _minute_target_schema, _write_minute_row_partition


TZ = ZoneInfo("Asia/Shanghai")
ROWS_PER_PARTITION = 512
SMALL_PARTITIONS = 6
LARGE_PARTITIONS = 48
MAX_ADDITIONAL_RSS_BYTES = 32 * 1024 * 1024


def _bar(partition_index: int, row_index: int) -> dict[str, object]:
    session = datetime(2024, 1, 1, 9, 31, tzinfo=TZ) + timedelta(
        days=partition_index
    )
    bar_end = session + timedelta(minutes=row_index)
    global_index = partition_index * ROWS_PER_PARTITION + row_index
    close = 100.0 + (global_index % 17) * 0.01 + global_index * 0.000001
    return {
        "instrument": "AG2406.XSGE",
        "bar_start": bar_end - timedelta(minutes=1),
        "bar_end": bar_end,
        "available_time": bar_end,
        "session_id": session.date().isoformat(),
        "completed": True,
        "quality_status": "pass",
        "source_snapshot_hash": "a" * 64,
        "source_partition_id": f"session-{partition_index:05d}",
        "open": close - 0.005,
        "close": close,
        "volume": 10_000.0 + global_index % 101,
        "avg": close - 0.002,
    }


def _target_storage_row(row: dict[str, object]) -> dict[str, object]:
    result = dict(row)
    result["portfolio_target_json"] = canonical_json(
        result.pop("portfolio_target")
    )
    return result


def _run_probe(output_root: Path, partition_count: int) -> dict[str, object]:
    import psutil

    process = psutil.Process()
    rss_start = _measured_rss_bytes(process)
    peak_rss = rss_start
    samples = 1

    def sample() -> None:
        nonlocal peak_rss, samples
        peak_rss = max(peak_rss, _measured_rss_bytes(process))
        samples += 1

    fixed_clock = datetime(2026, 1, 1, tzinfo=TZ)
    feature_stream = IntradayFeatureStream(
        decision_time=fixed_clock,
        feature_ids=("lagged_return", "volume_ratio"),
        lookback_bars=8,
        warmup_bars=8,
        gap_policy="fail",
        cross_session=False,
        adjustment_mode="none",
        asset_class="cn_future",
        interval_minutes=1,
    )
    label_stream = IntradayLabelStream(
        entry_event="next_bar_open",
        exit_event="bar_close",
        horizon_bars=2,
        overlap=True,
        adjustment_mode="none",
        asset_class="cn_future",
        interval_minutes=1,
    )
    target_count = 0
    label_count = 0
    max_feature_windows = 0
    for partition_index in range(partition_count):
        features: list[dict[str, object]] = []
        labels: list[dict[str, object]] = []
        signals: list[dict[str, object]] = []
        targets: list[dict[str, object]] = []
        for row_index in range(ROWS_PER_PARTITION):
            row = _bar(partition_index, row_index)
            feature = feature_stream.consume(row)
            if feature is not None:
                feature = dict(feature)
                signal = dict(build_intraday_signal_row(
                    feature,
                    feature_id="lagged_return",
                    rule="greater_than",
                    threshold=0.0,
                ))
                target = dict(build_intraday_target_row(
                    signal,
                    asset_class="cn_future",
                    target_quantity_per_signal=1,
                    leverage_limit=20.0,
                ))
                features.append(feature)
                signals.append(signal)
                targets.append(target)
            label = label_stream.consume(row)
            if label is not None:
                labels.append(dict(label))
        max_feature_windows = max(max_feature_windows, len(feature_stream.history))
        target_count += len(targets)
        label_count += len(labels)
        sample()
        partition_root = output_root / f"partition-{partition_index:05d}"
        _write_minute_row_partition(
            partition_root / "features.parquet",
            rows=features,
            schema=_minute_feature_schema(
                ("lagged_return", "volume_ratio"), pre=False
            ),
        )
        _write_minute_row_partition(
            partition_root / "labels.parquet",
            rows=labels,
            schema=_minute_label_schema(pre=False),
        )
        _write_minute_row_partition(
            partition_root / "signals.parquet",
            rows=signals,
            schema=_minute_signal_schema(),
        )
        _write_minute_row_partition(
            partition_root / "targets.parquet",
            rows=targets,
            schema=_minute_target_schema(),
            transform=_target_storage_row,
        )
        sample()

    profile_start = int(
        datetime(2023, 12, 20, tzinfo=TZ).timestamp() * 1_000_000_000
    )
    profile = MinuteStatisticsProfile(
        ("candidate",),
        profile_start,
        profile_start + 60_000_000_000,
        int(
            (
                datetime(2024, 1, 1, tzinfo=TZ)
                + timedelta(days=partition_count + 2)
            ).timestamp()
            * 1_000_000_000
        ),
        2,
        24 * 60 * 60 * 1_000_000_000,
        "benjamini_yekutieli",
        0.05,
        30,
        fixed_clock.isoformat(),
    )
    emitted_observations = 0
    emitted_assignments = 0

    def observations():
        nonlocal emitted_observations
        index = 0
        stream = IntradayLabelStream(
            entry_event="next_bar_open",
            exit_event="bar_close",
            horizon_bars=2,
            overlap=True,
            adjustment_mode="none",
            asset_class="cn_future",
            interval_minutes=1,
        )
        for partition_index in range(partition_count):
            for row_index in range(ROWS_PER_PARTITION):
                label = stream.consume(_bar(partition_index, row_index))
                if label is None:
                    continue
                index += 1
                if index % ROWS_PER_PARTITION == 0:
                    sample()
                yield MinuteLabelReturn(
                    "candidate",
                    f"candidate:{index:08d}",
                    int(label["decision_time"].timestamp() * 1_000_000_000),
                    int(label["label_start"].timestamp() * 1_000_000_000),
                    int(label["label_end"].timestamp() * 1_000_000_000),
                    float(label["future_return"]),
                )

    def emit_observation(_row: object) -> None:
        nonlocal emitted_observations
        emitted_observations += 1

    def emit_assignment(_row: object) -> None:
        nonlocal emitted_assignments
        emitted_assignments += 1

    statistics = stream_minute_statistics_artifact(
        observations=observations(),
        profile=profile,
        emit_observation=emit_observation,
        emit_assignment=emit_assignment,
    )
    sample()
    return {
        "rss_measurement_status": "measured",
        "rss_samples": samples,
        "rss_start_bytes": rss_start,
        "peak_rss_bytes": peak_rss,
        "rss_growth_bytes": max(0, peak_rss - rss_start),
        "partition_count": partition_count,
        "rows_per_partition": ROWS_PER_PARTITION,
        "input_rows": partition_count * ROWS_PER_PARTITION,
        "target_count": target_count,
        "label_count": label_count,
        "statistic_observation_count": int(
            statistics["observation_table"]["row_count"]
        ),
        "emitted_observations": emitted_observations,
        "emitted_assignments": emitted_assignments,
        "max_feature_windows": max_feature_windows,
    }


def _subprocess_probe(output_root: Path, partition_count: int) -> dict[str, object]:
    completed = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "--probe",
            str(output_root),
            str(partition_count),
        ],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise AssertionError(
            "分钟 RSS 规模探针失败，不能把未测得写成 0："
            f"{completed.stderr or completed.stdout}"
        )
    return json.loads(completed.stdout)


def test_minute_streaming_memory_is_bounded_by_partition_and_window(
    tmp_path: Path,
) -> None:
    small = _subprocess_probe(tmp_path / "small", SMALL_PARTITIONS)
    large = _subprocess_probe(tmp_path / "large", LARGE_PARTITIONS)

    assert small["rss_measurement_status"] == "measured"
    assert large["rss_measurement_status"] == "measured"
    assert small["peak_rss_bytes"] > 0 and large["peak_rss_bytes"] > 0
    assert small["rss_samples"] >= SMALL_PARTITIONS * 2
    assert large["rss_samples"] >= LARGE_PARTITIONS * 2
    assert large["input_rows"] == small["input_rows"] * 8
    assert small["rows_per_partition"] == large["rows_per_partition"]
    assert small["max_feature_windows"] == large["max_feature_windows"] == 1
    assert large["peak_rss_bytes"] <= (
        small["peak_rss_bytes"] + MAX_ADDITIONAL_RSS_BYTES
    )
    assert large["statistic_observation_count"] == large["label_count"]
    assert large["emitted_observations"] == large["label_count"]
    assert large["emitted_assignments"] == large["label_count"]


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--probe":
    print(canonical_json(_run_probe(Path(sys.argv[2]), int(sys.argv[3]))))
