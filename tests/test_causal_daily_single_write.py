"""日频因果最终分区首写即保留metadata，记录身份与原格式一致。"""
import json
from types import SimpleNamespace as NS

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime.project_causal_execution import _write_daily_causal_artifact
from research_pipeline.runtime.walk_forward_model_execution import _write_partitioned_artifact
from test_project_causal_daily import _daily
from research_pipeline.platform.project_causal_contract import parse_causal_plan


def reference_daily_writer(staging, commits, external, plan, environment):
    """固定的原两次写入参考，用于同输入差分。"""
    name = "features" if plan.kind == "feature" else "labels"
    schemas = []

    def frames():
        for commit in commits:
            external.verify(commit.semantic_hash)
            for relative in commit.files:
                if relative.endswith(".parquet"):
                    with pq.ParquetFile(external.objects_root / commit.semantic_hash / relative) as reader:
                        schemas.append(reader.schema_arrow)
                        frame = reader.read().to_pandas()
                    columns = (("observation_time", "available_time", "decision_time", "max_source_observation_time", "max_source_available_time")
                        if plan.kind == "feature" else ("decision_time", "label_start_time", "label_end_time", "first_actual_observation_time", "last_actual_observation_time", "available_time"))
                    for column in columns:
                        if column in frame:
                            frame[column] = pd.to_datetime(frame[column], utc=True, errors="raise")
                    yield frame

    _write_partitioned_artifact(staging, partitioned_tables={name: frames()}, tables=lambda: {}, status="pass",
        extra={"contract_version": "project-causal-daily-v1", "semantics_hash": environment.semantics.semantics_hash,
               "causal_plan": plan.to_dict()})
    for index, source in enumerate(schemas):
        if b"research_pipeline_causal_lineage" not in (source.metadata or {}):
            continue
        path = staging / name / f"part-{index:05d}.parquet"
        table = pq.ParquetFile(path).read()
        fields = [field.with_metadata(source.field(field.name).metadata) for field in table.schema]
        schema = pa.schema(fields, metadata={**(table.schema.metadata or {}), **(source.metadata or {})})
        pq.write_table(table.cast(schema), path)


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
    reference = tmp_path / "reference"
    reference_daily_writer(reference, *inputs)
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
    assert len(writes) == 3 and not output_reads
    assert json.loads((target / "artifact-metadata.json").read_text()) == json.loads((reference / "artifact-metadata.json").read_text())
    for path in reference.rglob("*.parquet"):
        expected = original_open(path).read()
        actual = original_open(target / path.relative_to(reference)).read()
        assert expected.equals(actual, check_metadata=True)
        assert expected.schema.equals(actual.schema, check_metadata=True)
