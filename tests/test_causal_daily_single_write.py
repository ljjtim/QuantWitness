"""日频因果分区直接沿用已挂载核心时间的完整文件。"""
import json
from types import SimpleNamespace as NS

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime.project_causal_execution import _write_daily_causal_artifact
from research_pipeline.runtime.external_artifact import parquet_descriptor
from test_project_causal_daily import _daily
from research_pipeline.platform.project_causal_contract import parse_causal_plan


def daily_inputs(root, kind, *, parts=3, rows=128, lineage=True):
    commits = []
    for index in range(parts):
        stamp = pd.Timestamp("2024-01-08T09:30:00+08:00") + pd.Timedelta(days=index)
        frame = pd.DataFrame({"entity_id": [f"S{row:05}" for row in range(rows)],
            "observation_session": [stamp.date()] * rows, "decision_time": [stamp] * rows,
            "value": [row / 100 for row in range(rows)]})
        if kind == "label":
            frame["horizon_sessions"] = 1
            frame["label_end_time"] = stamp + pd.Timedelta(hours=5, minutes=30)
            frame["available_time"] = stamp + pd.Timedelta(days=1)
        else:
            frame["window_sessions"] = 2
            frame["feature_id"] = "fixture"
            frame["max_source_observation_time"] = stamp - pd.Timedelta(days=1)
            frame["max_source_available_time"] = stamp
        table = pa.Table.from_pandas(frame, preserve_index=False)
        if lineage:
            field_index = table.schema.get_field_index("decision_time")
            schema = table.schema.set(field_index, table.schema.field(field_index).with_metadata(
                {b"research_pipeline_causal_date_contract": b"fixture"}))
            table = table.cast(schema).replace_schema_metadata({**table.schema.metadata,
                b"research_pipeline_causal_lineage": json.dumps([{"source": index}]).encode()})
        path = root / str(index) / "values.parquet"
        path.parent.mkdir(parents=True)
        pq.write_table(table, path)
        commits.append(NS(semantic_hash=str(index), files=(path.name,)))
    external = NS(objects_root=root, verify=lambda identity: None)
    return commits, external, parse_causal_plan(_daily(kind)), NS(semantics=NS(semantics_hash="a" * 64))


@pytest.mark.parametrize("kind", ["feature", "label"])
@pytest.mark.parametrize("lineage", [False, True])
def test_daily_single_write_matches_records_schema_metadata_and_manifest(tmp_path, monkeypatch, kind, lineage):
    inputs = daily_inputs(tmp_path / "source", kind, lineage=lineage)
    target = tmp_path / "target"
    writes, output_reads = [], []
    original_write, original_open = pq.write_table, pq.ParquetFile

    def record_write(table, path, **kwargs):
        writes.append(str(path))
        return original_write(table, path, **kwargs)

    def record_open(path, *args, **kwargs):
        if str(path).startswith(str(target)):
            output_reads.append(str(path))
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(pq, "write_table", record_write)
    monkeypatch.setattr(pq, "ParquetFile", record_open)
    _write_daily_causal_artifact(target, *inputs)
    assert not writes and not output_reads
    metadata = json.loads((target / "artifact-metadata.json").read_text())
    name = "features" if kind == "feature" else "labels"
    for index, part in enumerate(metadata["table_partitions"][name]):
        path = target / name / part["path"]
        assert path.read_bytes() == (tmp_path / "source" / str(index) / "values.parquet").read_bytes()
        assert parquet_descriptor(path) == part
