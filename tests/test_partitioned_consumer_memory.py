from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from research_pipeline.research.dataframe_budget import (
    PandasFrameBudget,
)
from research_pipeline.runtime.walk_forward_model_execution import (
    ModelMainlineError,
    _load_table,
    _write_partitioned_artifact,
)
def test_full_matrix_consumer_rejects_before_materialization(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "model"
    _write_partitioned_artifact(
        root, partitioned_tables={
            "samples": (pd.DataFrame({"sample_id": [f"sample-{index}" for index in range(10_000)]}),),
        }, tables=lambda: {}, status="pass", extra={},
    )

    def forbidden_batches(*_args, **_kwargs):
        raise AssertionError("footer 已判定超预算后不得读取数据页")

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden_batches)
    with pytest.raises(ModelMainlineError, match="完整矩阵 footer 预检"):
        _load_table(
            root,
            "samples",
            frame_budget=PandasFrameBudget(1_024),
        )
