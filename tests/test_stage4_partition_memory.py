from __future__ import annotations

import gc
import json
from pathlib import Path
import subprocess
import sys

import numpy as np
import pandas as pd

from tests.resource_measurement import measured_rss_bytes as _measured_rss_bytes
from research_pipeline.platform import canonical_json
from research_pipeline.research.dataframe_budget import PandasFrameBudget
from research_pipeline.runtime.walk_forward_model_execution import (
    _iter_table_frames,
    _write_partitioned_artifact,
)


ROWS_PER_PARTITION = 4_096
SMALL_PARTITIONS = 4
LARGE_PARTITIONS = 32
MAX_ADDITIONAL_RSS_BYTES = 32 * 1024 * 1024


def _partition(index: int) -> pd.DataFrame:
    row_numbers = np.arange(ROWS_PER_PARTITION)
    return pd.DataFrame(
        {
            "fold_id": [f"fold-{index:04d}"] * ROWS_PER_PARTITION,
            "fold_role": ["validation"] * ROWS_PER_PARTITION,
            "sample_id": [
                f"sample-{index:04d}-{row:06d}" for row in row_numbers
            ],
            "target": row_numbers.astype(float) / ROWS_PER_PARTITION,
            "x1": np.sin(row_numbers / 17.0),
            "x2": np.cos(row_numbers / 23.0),
        }
    )


def _write_artifact(root: Path, partition_count: int) -> None:
    _write_partitioned_artifact(
        root,
        partitioned_tables={
            "transformed_samples": (_partition(index) for index in range(partition_count)),
        },
        tables=lambda: {},
        status="pass",
        extra={},
    )


def _run_probe(root: Path, partition_count: int) -> dict[str, object]:
    import psutil

    _write_artifact(root, partition_count)
    gc.collect()
    process = psutil.Process()
    rss_start = _measured_rss_bytes(process)
    peak_rss = rss_start
    samples = 1
    seen_rows = 0
    budget = PandasFrameBudget(64 * 1024 * 1024)
    for frame in _iter_table_frames(
        root,
        "transformed_samples",
        frame_budget=budget,
    ):
        seen_rows += len(frame)
        peak_rss = max(peak_rss, _measured_rss_bytes(process))
        samples += 1
    return {
        "rss_measurement_status": "measured",
        "rss_samples": samples,
        "rss_start_bytes": rss_start,
        "peak_rss_bytes": peak_rss,
        "rss_growth_bytes": max(0, peak_rss - rss_start),
        "partition_count": partition_count,
        "rows_per_partition": ROWS_PER_PARTITION,
        "input_rows": partition_count * ROWS_PER_PARTITION,
        "seen_rows": seen_rows,
        "budget_peak_required_bytes": budget.peak_required_bytes,
    }


def _subprocess_probe(root: Path, partition_count: int) -> dict[str, object]:
    completed = subprocess.run(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "--probe",
            str(root),
            str(partition_count),
        ],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise AssertionError(
            "阶段四 RSS 规模探针失败，不能把未测得写成 0："
            f"{completed.stderr or completed.stdout}"
        )
    return json.loads(completed.stdout)


def test_stage4_partition_consumer_memory_is_independent_of_partition_count(
    tmp_path: Path,
) -> None:
    small = _subprocess_probe(tmp_path / "small", SMALL_PARTITIONS)
    large = _subprocess_probe(tmp_path / "large", LARGE_PARTITIONS)

    assert small["rss_measurement_status"] == "measured"
    assert large["rss_measurement_status"] == "measured"
    assert small["peak_rss_bytes"] > 0 and large["peak_rss_bytes"] > 0
    assert small["rss_samples"] >= SMALL_PARTITIONS + 1
    assert large["rss_samples"] >= LARGE_PARTITIONS + 1
    assert large["input_rows"] == small["input_rows"] * 8
    assert small["rows_per_partition"] == large["rows_per_partition"]
    assert small["seen_rows"] == small["input_rows"]
    assert large["seen_rows"] == large["input_rows"]
    assert large["peak_rss_bytes"] <= (
        small["peak_rss_bytes"] + MAX_ADDITIONAL_RSS_BYTES
    )
    assert large["budget_peak_required_bytes"] <= 64 * 1024 * 1024


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--probe":
    print(canonical_json(_run_probe(Path(sys.argv[2]), int(sys.argv[3]))))
