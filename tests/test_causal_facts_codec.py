"""因果事实列式传递的精确往返、体积及损坏拒绝。"""

from __future__ import annotations

import json
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime.causal_facts_codec import read_causal_facts, write_causal_facts
from research_pipeline.runtime.errors import RuntimeIntegrityError


@pytest.fixture(autouse=True)
def reject_database_access(monkeypatch):
    import duckdb

    def reject(*args, **kwargs):
        raise AssertionError("因果事实编解码测试不得连接数据库")

    monkeypatch.setattr(sqlite3, "connect", reject)
    monkeypatch.setattr(duckdb, "connect", reject)


def _facts(count=4, *, label=False):
    from datetime import date

    sources = [f"partition-{i:02d}/" + "a" * 64 for i in range(65 if count == 8192 else 8)]
    stamp = pa.scalar(1704178800123456789, type=pa.timestamp("ns", tz="Asia/Shanghai"))
    columns = {
        "entity_id": pa.array([f"S{i}" for i in range(count)], type=pa.string()),
        "observation_session": pa.repeat(pa.scalar(date(2024, 1, 2)), count),
        "decision_time": pa.repeat(stamp, count),
    }
    if label:
        columns["horizon_sessions"] = pa.repeat(1, count)
        columns["available_time"] = pa.repeat(stamp, count)
    else:
        columns["feature_id"] = pa.repeat("factor", count)
        columns["max_source_observation_time"] = pa.repeat(stamp, count)
        columns["source_partition_ids"] = pa.repeat(pa.scalar(sources), count)
    return {"key_columns": ["entity_id", "observation_session",
                            "horizon_sessions" if label else "feature_id"],
            "lineage": [{"port": "bars", "source_partition_ids": sources}],
            "table": pa.table(columns)}


@pytest.mark.parametrize("count", [8192, 65536])
@pytest.mark.parametrize("label", [False, True])
def test_exact_columnar_roundtrip(tmp_path, label, count):
    facts = _facts(count, label=label)
    descriptor = write_causal_facts(facts, tmp_path)
    assert descriptor["version"] == "causal-facts-v2"
    assert len(descriptor["source_partition_lists"]) == int(not label)
    assert len(json.dumps(descriptor)) < 16384
    path = tmp_path / descriptor["path"]
    assert pq.read_metadata(path).num_row_groups == count // 8192
    assert "source_partition_ids" not in pq.read_schema(path).names
    assert path.stat().st_size + len(json.dumps(descriptor)) < facts["table"].nbytes / (2 if label else 10)
    actual = read_causal_facts(json.loads(json.dumps(descriptor)), tmp_path)
    assert actual["table"].equals(facts["table"], check_metadata=True)
    assert actual["lineage"] == facts["lineage"]
    assert actual["key_columns"] == facts["key_columns"]


@pytest.mark.parametrize("label", [False, True])
def test_reject_empty(tmp_path, label):
    with pytest.raises(RuntimeIntegrityError, match="不能为空"):
        facts = _facts(label=label)
        facts["table"] = facts["table"].slice(0, 0)
        write_causal_facts(facts, tmp_path)


def test_reject_inconsistent_sources(tmp_path):
    facts = _facts()
    table = facts["table"]
    facts["table"] = table.set_column(table.num_columns - 1, "source_partition_ids",
                                      pa.array([["a"], ["b"], ["a"], ["a"]]))
    with pytest.raises(RuntimeIntegrityError, match="来源"):
        write_causal_facts(facts, tmp_path)
    facts["table"] = table.drop(["source_partition_ids"])
    with pytest.raises(RuntimeIntegrityError, match="来源"):
        write_causal_facts(facts, tmp_path)


def test_mixed_scalar_keys_roundtrip_and_attach(tmp_path):
    from research_pipeline.runtime.project_causal import _key_array
    from research_pipeline.platform.causal_time import attach_core_time_facts_arrow

    facts = _facts()
    keys = _key_array((2**60 + 3, 1.5, True, "s"))
    table = facts["table"].set_column(0, "entity_id", keys)
    facts["table"] = table.append_column("max_source_available_time", table["decision_time"])
    actual = read_causal_facts(write_causal_facts(facts, tmp_path), tmp_path)
    assert actual["table"].equals(facts["table"])
    values = table.select(facts["key_columns"]).take([3, 0, 2, 1])
    result = attach_core_time_facts_arrow(values, actual["table"],
                                          key_columns=facts["key_columns"], is_feature=True)
    assert result.select(facts["key_columns"]).equals(values)


def _rewrite(tmp_path, descriptor, transform):
    path = tmp_path / descriptor["path"]
    table = pq.read_table(path)
    pq.write_table(transform(table), path)


@pytest.mark.parametrize("reference", [-1, 1, None, 0.5])
def test_reject_invalid_source_reference(tmp_path, reference):
    descriptor = write_causal_facts(_facts(), tmp_path)

    def corrupt(table):
        index = table.schema.get_field_index("__source_partition_ids_ref")
        return table.set_column(index, "__source_partition_ids_ref", pa.array([reference] * table.num_rows))

    _rewrite(tmp_path, descriptor, corrupt)
    with pytest.raises(RuntimeIntegrityError, match="引用"):
        read_causal_facts(descriptor, tmp_path)


@pytest.mark.parametrize("kind", ["descriptor", "parquet"])
def test_reject_row_count_mismatch(tmp_path, kind):
    descriptor = write_causal_facts(_facts(), tmp_path)
    if kind == "descriptor":
        descriptor["row_count"] += 1
    else:
        _rewrite(tmp_path, descriptor, lambda table: table.slice(1))
    with pytest.raises(RuntimeIntegrityError, match="行数"):
        read_causal_facts(descriptor, tmp_path)


def test_reject_missing_key_column(tmp_path):
    descriptor = write_causal_facts(_facts(), tmp_path)
    _rewrite(tmp_path, descriptor, lambda table: table.drop(["entity_id"]))
    with pytest.raises(RuntimeIntegrityError, match="键列"):
        read_causal_facts(descriptor, tmp_path)


@pytest.mark.parametrize("path", ["../records.parquet", "outputs/records.parquet",
                                   "causal-facts/../../outside.parquet"])
def test_reject_path_escape(tmp_path, path):
    descriptor = write_causal_facts(_facts(), tmp_path)
    descriptor["path"] = path
    with pytest.raises(RuntimeIntegrityError, match="路径"):
        read_causal_facts(descriptor, tmp_path)


def test_reject_absolute_path(tmp_path):
    descriptor = write_causal_facts(_facts(), tmp_path)
    descriptor["path"] = str((tmp_path / descriptor["path"]).resolve())
    with pytest.raises(RuntimeIntegrityError, match="相对路径"):
        read_causal_facts(descriptor, tmp_path)


def test_reject_missing_or_corrupt_file(tmp_path):
    descriptor = write_causal_facts(_facts(), tmp_path)
    path = tmp_path / descriptor["path"]
    path.unlink()
    with pytest.raises(RuntimeIntegrityError, match="不存在"):
        read_causal_facts(descriptor, tmp_path)
    path.write_bytes(b"invalid parquet")
    with pytest.raises(RuntimeIntegrityError, match="读取失败"):
        read_causal_facts(descriptor, tmp_path)


def test_reject_old_or_unknown_version(tmp_path):
    with pytest.raises(RuntimeIntegrityError, match="版本"):
        read_causal_facts(_facts(), tmp_path)
    descriptor = write_causal_facts(_facts(), tmp_path)
    descriptor["version"] = "causal-facts-v1"
    with pytest.raises(RuntimeIntegrityError, match="版本"):
        read_causal_facts(descriptor, tmp_path)


@pytest.mark.parametrize("keys", [[], ["entity_id", "entity_id"], ["missing"], ["source_partition_ids"]])
def test_reject_invalid_key_columns_on_write(tmp_path, keys):
    facts = _facts()
    facts["key_columns"] = keys
    with pytest.raises(RuntimeIntegrityError, match="键列"):
        write_causal_facts(facts, tmp_path)


def test_reject_null_key(tmp_path):
    facts = _facts()
    facts["table"] = facts["table"].set_column(0, "entity_id", pa.nulls(4))
    with pytest.raises(RuntimeIntegrityError, match="空值"):
        write_causal_facts(facts, tmp_path)
