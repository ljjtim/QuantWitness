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
    sources = [f"source/partition-{index:02d}/" + "a" * 64 for index in range(65)]
    records = []
    for index in range(count):
        row = {"entity_id": f"股票-{index:06d}",
               "observation_session": "2024-01-02T00:00:00.000000000Z",
               "decision_time": "2024-01-02T07:00:00.123456789Z"}
        if label:
            row.update({"horizon_sessions": 2,
                        "first_actual_observation_time": "2024-01-03T01:31:00.000000000Z",
                        "last_actual_observation_time": "2024-01-04T07:00:00.000000000Z",
                        "available_time": "2024-01-04T07:01:00.000000000Z"})
        else:
            row.update({"window_sessions": 20, "feature_id": "momentum",
                        "max_source_observation_time": "2024-01-02T06:59:00.000000000Z",
                        "source_partition_ids": list(sources),
                        "max_source_available_time": "2024-01-02T06:59:01.000000000Z"})
        records.append(row)
    keys = ["entity_id", "observation_session"] + (
        ["horizon_sessions"] if label else ["window_sessions", "feature_id"])
    return {"key_columns": keys, "lineage": [{"port": "bars", "source_partition_ids": sources}],
            "records": records}


def _assert_exact(actual, expected):
    assert actual == expected
    assert type(actual["records"]) is list
    for row, original in zip(actual["records"], expected["records"]):
        assert list(row) == list(original)
        for name in original:
            assert type(row[name]) is type(original[name])


@pytest.mark.parametrize("label", [False, True])
def test_large_roundtrip_and_size(tmp_path, label, record_property):
    facts = _facts(8192, label=label)
    descriptor = write_causal_facts(facts, tmp_path)
    _assert_exact(read_causal_facts(json.loads(json.dumps(descriptor)), tmp_path), facts)
    assert set(descriptor) == {"version", "path", "row_count", "key_columns", "lineage",
                               "source_partition_lists"}
    assert descriptor["row_count"] == 8192
    assert descriptor["source_partition_lists"] == ([] if label else [facts["records"][0]["source_partition_ids"]])
    parquet_path = tmp_path / descriptor["path"]
    assert parquet_path.is_relative_to(tmp_path / "causal-facts")
    assert not (tmp_path / "outputs").exists()
    table = pq.read_table(parquet_path)
    assert "source_partition_ids" not in table.column_names
    if not label:
        assert pa.types.is_integer(table.schema.field("__source_partition_ids_ref").type)
        assert set(table.column("__source_partition_ids_ref").to_pylist()) == {0}
    total = parquet_path.stat().st_size + len(json.dumps(descriptor, ensure_ascii=False).encode("utf-8"))
    original_size = len(json.dumps(facts, ensure_ascii=False).encode("utf-8"))
    assert total < original_size / (10 if not label else 2)
    record_property("json_bytes", original_size)
    record_property("encoded_bytes", total)


def test_65536_records_roundtrip_in_multiple_row_groups(tmp_path):
    facts = _facts(65536)
    descriptor = write_causal_facts(facts, tmp_path)
    _assert_exact(read_causal_facts(descriptor, tmp_path), facts)
    with pq.ParquetFile(tmp_path / descriptor["path"]) as parquet:
        assert parquet.metadata.num_rows == 65536
        assert parquet.num_row_groups == 8


@pytest.mark.parametrize("label", [False, True])
def test_empty_records_are_explicit(tmp_path, label):
    facts = _facts(0, label=label)
    descriptor = write_causal_facts(facts, tmp_path)
    assert descriptor["row_count"] == 0
    assert descriptor["source_partition_lists"] == []
    _assert_exact(read_causal_facts(descriptor, tmp_path), facts)
    table = pq.read_table(tmp_path / descriptor["path"])
    assert table.num_rows == 0
    assert table.column_names == facts["key_columns"]


def test_multiple_source_lists_keep_order_and_duplicates(tmp_path):
    facts = _facts()
    lists = [["b", "a", "b"], [], ["a", "b"]]
    for row, sources in zip(facts["records"], [lists[0], lists[1], lists[2], lists[0]]):
        row["source_partition_ids"] = sources
    descriptor = write_causal_facts(facts, tmp_path)
    assert descriptor["source_partition_lists"] == lists
    actual = read_causal_facts(descriptor, tmp_path)
    _assert_exact(actual, facts)
    actual["records"][0]["source_partition_ids"].append("额外来源")
    assert actual["records"][3]["source_partition_ids"] == lists[0]
    assert descriptor["source_partition_lists"] == lists


def test_scalar_key_types_and_nanosecond_strings(tmp_path):
    scalars = ["001", 7, 2.5, True, False, 2**60 + 1, 1.0]
    facts = {"key_columns": ["key"], "lineage": [], "records": [
        {"key": key, "int_key": 2**60 + index, "float_key": 0.5 + index,
         "bool_key": index % 2 == 0, "time": "2024-01-02T07:00:00.123456789+08:00",
         "optional": None if index == 0 else "ok"}
        for index, key in enumerate(scalars)
    ]}
    _assert_exact(read_causal_facts(write_causal_facts(facts, tmp_path), tmp_path), facts)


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
    descriptor["version"] = "causal-facts-v0"
    with pytest.raises(RuntimeIntegrityError, match="版本"):
        read_causal_facts(descriptor, tmp_path)


@pytest.mark.parametrize("keys", [[], ["entity_id", "entity_id"], ["missing"], ["source_partition_ids"]])
def test_reject_invalid_key_columns_on_write(tmp_path, keys):
    facts = _facts()
    facts["key_columns"] = keys
    with pytest.raises(RuntimeIntegrityError, match="键列"):
        write_causal_facts(facts, tmp_path)


def test_reject_inconsistent_record_columns(tmp_path):
    facts = _facts()
    facts["records"][1].pop("feature_id")
    with pytest.raises(RuntimeIntegrityError, match="列不一致"):
        write_causal_facts(facts, tmp_path)
