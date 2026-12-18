"""有界因果事实的列式传递；来源清单在描述中共享，保留 Arrow 键列和纳秒时钟。"""

from __future__ import annotations

from research_pipeline.platform.stage_timing import timed
from collections.abc import Mapping
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .errors import RuntimeIntegrityError


_VERSION = "causal-facts-v2"
_PATH = "causal-facts/records.parquet"
_SOURCE = "source_partition_ids"
_REFERENCE = "__source_partition_ids_ref"


def _key_columns(value: object) -> list[str]:
    if (not isinstance(value, list) or not value
            or any(not isinstance(name, str) or not name for name in value)
            or len(set(value)) != len(value)
            or _SOURCE in value or _REFERENCE in value):
        raise RuntimeIntegrityError("因果事实必须声明非空、唯一的标量键列")
    return list(value)


def _source_lists(value: object) -> list[list[str]]:
    if (not isinstance(value, list) or any(
        not isinstance(row, list) or any(not isinstance(item, str) or not item for item in row)
        for row in value
    )):
        raise RuntimeIntegrityError("因果事实共享来源必须是字符串列表的列表")
    return [list(row) for row in value]


def _path(root: Path, relative: object) -> Path:
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise RuntimeIntegrityError("因果事实路径必须是相对路径")
    base = root.resolve()
    path = (base / relative).resolve()
    if not path.is_relative_to(base / "causal-facts"):
        raise RuntimeIntegrityError("因果事实路径超出 attempt 的 causal-facts 目录")
    return path


def _require_batch(table, keys):
    if not isinstance(table, pa.Table) or not table.num_rows:
        raise RuntimeIntegrityError("因果事实键批不能为空")
    names = table.column_names
    if len(set(names)) != len(names) or not set(keys) <= set(names):
        raise RuntimeIntegrityError("因果事实缺少键列或列不一致")
    if "max_source_observation_time" in names and _SOURCE not in names:
        raise RuntimeIntegrityError("因果事实缺少来源列")
    if any(table[key].null_count for key in keys):
        raise RuntimeIntegrityError("因果事实键列不能含空值")


@timed("codec")
def write_causal_facts(facts: Mapping, root: Path) -> dict:
    """在 attempt_root/causal-facts 写入事实，返回可直接放入 JSON 的描述。"""
    keys = _key_columns(facts.get("key_columns"))
    table = facts.get("table")
    _require_batch(table, keys)
    lineage = facts.get("lineage")
    if not isinstance(lineage, list) or not lineage or _REFERENCE in table.column_names:
        raise RuntimeIntegrityError("因果事实 lineage 或来源引用无效")
    shared = []
    if _SOURCE in table.column_names:
        # 核心每批只生成一组来源，跨进程只传一次，索引严格为零。
        sources = table[_SOURCE]
        shared = _source_lists([sources[0].as_py()])
        if (not shared[0] or not sources.combine_chunks().equals(pa.repeat(sources[0], len(table)))):
            raise RuntimeIntegrityError("因果事实来源缺失或同批不一致")
        table = table.set_column(table.schema.get_field_index(_SOURCE), _REFERENCE,
                                 pa.repeat(pa.scalar(0, type=pa.int32()), len(table)))
    try:
        path = _path(root, _PATH)
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, path, compression="zstd", row_group_size=8192)
    except (OSError, pa.ArrowException, OverflowError) as exc:
        raise RuntimeIntegrityError(f"因果事实 Parquet 写入失败: {exc}") from exc
    return {"version": _VERSION, "path": _PATH, "row_count": len(table),
            "key_columns": keys, "lineage": lineage, "source_partition_lists": shared}


@timed("codec")
def read_causal_facts(descriptor: Mapping, root: Path) -> dict:
    """读取当前描述协议，按原行序恢复带类型的键、时间列与共享来源。"""
    if descriptor.get("version") != _VERSION:
        raise RuntimeIntegrityError("因果事实描述版本不匹配")
    keys = _key_columns(descriptor.get("key_columns"))
    count = descriptor.get("row_count")
    lineage = descriptor.get("lineage")
    shared = _source_lists(descriptor.get("source_partition_lists"))
    if type(count) is not int or count < 0 or not isinstance(lineage, list) or not lineage:
        raise RuntimeIntegrityError("因果事实行数或 lineage 无效")
    path = _path(root, descriptor.get("path"))
    if not path.is_file():
        raise RuntimeIntegrityError("因果事实 Parquet 文件不存在")
    try:
        # ParquetFile 读取单文件，避免目录名被解释为分区列。
        with pq.ParquetFile(path) as parquet:
            if parquet.metadata.num_rows != count:
                raise RuntimeIntegrityError("因果事实 Parquet 行数与描述不一致")
            table = parquet.read(use_threads=False)
    except (OSError, pa.ArrowException) as exc:
        raise RuntimeIntegrityError(f"因果事实 Parquet 读取失败: {exc}") from exc
    names = table.column_names
    if (len(set(names)) != len(names) or not set(keys) <= set(names) or _SOURCE in names
            or (shared and _REFERENCE not in names)):
        raise RuntimeIntegrityError("因果事实 Parquet 缺少键列或来源引用列")
    if _REFERENCE in names:
        refs = table[_REFERENCE]
        if (len(shared) != 1 or not shared[0] or refs.type != pa.int32()
                or refs.null_count or pc.any(pc.not_equal(refs, 0)).as_py()):
            raise RuntimeIntegrityError("因果事实来源引用无效")
        table = table.set_column(names.index(_REFERENCE), _SOURCE,
                                 pa.repeat(pa.scalar(shared[0], type=pa.list_(pa.string())), count))
    _require_batch(table, keys)
    return {"key_columns": keys, "lineage": lineage, "table": table}
