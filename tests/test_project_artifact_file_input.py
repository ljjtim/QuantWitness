from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime.project_table_input import ProjectTableInput


def _input(root: Path) -> ProjectTableInput:
    (root / "metadata").mkdir(parents=True)
    (root / "metadata" / "facts.json").write_text(
        json.dumps({"claim_ceiling": "research_observation"}),
        encoding="utf-8",
    )
    (root / "tables").mkdir()
    pq.write_table(
        pa.table({"stage": ["R0", "S0"], "status": ["PASS", "NOT_RUN"]}),
        root / "tables" / "stages.parquet",
    )
    pq.write_table(
        pa.table({"metric": ["count"], "value": [2]}),
        root / "tables" / "metrics.parquet",
    )
    files = tuple(
        {
            "relative_path": path.relative_to(root).as_posix(),
            "byte_size": path.stat().st_size,
        }
        for path in sorted(root.rglob("*"))
        if path.is_file()
    )
    return ProjectTableInput(
        port="outcomes",
        artifact_type="research.stage-outcomes.v1",
        source_identity="artifact-identity",
        source_root=root,
        files=files,
        homogeneous_parquet=False,
    )


def test_bound_artifact_exposes_only_committed_named_files(tmp_path: Path) -> None:
    artifact = _input(tmp_path / "artifact")
    assert artifact.file_paths == (
        "metadata/facts.json",
        "tables/metrics.parquet",
        "tables/stages.parquet",
    )
    assert artifact.read_json("metadata/facts.json") == {
        "claim_ceiling": "research_observation"
    }
    with pytest.raises(ValueError, match="可用文件: metadata/facts.json") as failure:
        artifact.read_json("../sibling.json")
    assert failure.value.error_code == "project_table_input_unknown_file"
    artifact.assert_complete()


def test_bound_artifact_reads_heterogeneous_parquet_by_exact_path(
    tmp_path: Path,
) -> None:
    artifact = _input(tmp_path / "artifact")
    batches = tuple(
        artifact.iter_file_batches(
            "tables/stages.parquet",
            columns=("stage", "status"),
            batch_size=1,
        )
    )
    assert pa.Table.from_batches(batches).to_pydict() == {
        "stage": ["R0", "S0"],
        "status": ["PASS", "NOT_RUN"],
    }
    artifact.assert_complete()
    with pytest.raises(ValueError, match="file_already_consumed"):
        tuple(
            artifact.iter_file_batches(
                "tables/stages.parquet",
                columns=("stage",),
            )
        )


def test_bound_artifact_rejects_incomplete_parquet_stream(tmp_path: Path) -> None:
    artifact = _input(tmp_path / "artifact")
    stream = artifact.iter_file_batches(
        "tables/stages.parquet",
        columns=("stage",),
        batch_size=1,
    )
    next(stream)
    stream.close()
    with pytest.raises(ValueError, match="not_fully_consumed"):
        artifact.assert_complete()
