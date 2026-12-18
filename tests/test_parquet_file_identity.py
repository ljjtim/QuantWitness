"""正式大表的物理身份、可信交接与按需验收。"""
import json
import os
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform import typed_canonical_hash
from research_pipeline.research.dataframe_budget import PandasFrameBudget
from research_pipeline.research.modeling import ModelMainlineError
from research_pipeline.runtime import external_artifact as store
from research_pipeline.runtime import walk_forward_model_execution as runtime


def _write(root, name="samples"):
    frames = [pd.DataFrame({"x": [value, value], "y": [10, 11]}) for value in (1, 2)]
    return runtime._write_partitioned_artifact(
        root, partitioned_tables={name: frames}, tables=lambda: {}, status="ok", extra={},
    )


@pytest.mark.parametrize("change", [
    "byte", "encoding", "missing", "replacement", "order", "truncate", "schema", "old",
])
def test_reject_damaged_partition_before_projection(tmp_path, change):
    payload = _write(tmp_path)
    path, other = sorted((tmp_path / "samples").glob("*.parquet"))
    table = pq.read_table(path)
    if change == "byte":
        info = path.stat()
        data = bytearray(path.read_bytes())
        data[20] ^= 1
        path.write_bytes(data)
        os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
    elif change == "encoding":
        pq.write_table(table, path, compression="gzip")
        assert pq.read_table(path).equals(table)
    elif change == "missing":
        path.unlink()
    elif change == "replacement":
        path.write_bytes(other.read_bytes())
    elif change == "truncate":
        pq.write_table(table.slice(0, 1), path)
    elif change == "schema":
        pq.write_table(table.rename_columns(["x", "other"]), path)
    else:
        items = payload["table_partitions"]["samples"]
        if change == "order":
            items.reverse()
            payload["table_hashes"]["samples"] = typed_canonical_hash(items)
        else:
            payload["table_hash_modes"]["samples"] = "partition-records-v1"
        payload.pop("artifact_hash")
        payload["artifact_hash"] = typed_canonical_hash(payload)
        (tmp_path / "artifact-metadata.json").write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ModelMainlineError):
        runtime._load_table(tmp_path, "samples", columns=("x",), frame_budget=PandasFrameBudget(2**25))


def test_only_selected_label_file_is_hashed(tmp_path, monkeypatch):
    _write(tmp_path, "labels")
    first, second = sorted((tmp_path / "labels").glob("*.parquet"))
    calls = []
    original = store.file_sha256

    def digest(path):
        calls.append(Path(path))
        assert path != second
        return original(path)

    monkeypatch.setattr(store, "file_sha256", digest)
    frame, _ = runtime._load_label_slice(
        tmp_path, columns=("y",), predicate=ds.field("x") == 1,
        frame_budget=PandasFrameBudget(2**25), label="开发",
    )
    assert frame.y.tolist() == [10, 11]
    assert calls == [first]


def test_single_scan_core_handoff_then_independent_validation(tmp_path, monkeypatch):
    external = store.ExternalArtifactStore(tmp_path / "external")
    staging = external.prepare()
    calls = []
    original = store.file_sha256

    def digest(path):
        if path.suffix == ".parquet":
            calls.append(path.name)
        return original(path)

    monkeypatch.setattr(store, "file_sha256", digest)
    with store.core_parquet_handoff(staging):
        metadata = _write(staging)
        commit = external.commit(staging, artifact_name="splits", artifact_type="research.model-split-manifest.v2")
    assert calls == ["part-00000.parquet", "part-00001.parquet"]
    for item in metadata["table_partitions"]["samples"]:
        key = "samples/" + item["path"]
        assert item["sha256"] == commit.files[key]
        assert item["schema_hash"] == commit.schema_hashes[key]
        assert item["row_count"] == commit.row_counts[key]
    runtime._load_table(external.objects_root / commit.semantic_hash, "samples",
                        frame_budget=PandasFrameBudget(2**25))
    assert len(calls) == 4
