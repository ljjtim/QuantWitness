"""Walk-forward 模型工件的共用元数据读写、分区校验与记录辅助。"""

from __future__ import annotations

from research_pipeline.platform.stage_timing import stage, timed
from contextlib import contextmanager
from datetime import datetime
import json
from pathlib import Path
import sys
import shutil
from typing import Iterable, Mapping

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .errors import RuntimeIntegrityError
from .external_artifact import parquet_descriptor
from .logical_table_verification import AUDIT_RECORDS, PARQUET_FILES, audit_table, verify_table_files
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.platform.canonical import typed_canonical_hash_streamed
from research_pipeline.research.dataframe_budget import (
    PandasFrameBudget,
    PandasFrameBudgetError,
)
from research_pipeline.research.modeling import ModelMainlineError, WALK_FORWARD_MODEL_VERSION
from research_pipeline.research.modeling.qlib import normalize_candidates
from research_pipeline.research.validation import (
    SplitFold,
    SplitManifest,
    build_search_manifest,
)


def _resolve_legacy_hook(name: str, default):
    """兼容仅在兼容入口模块上打补丁的既有测试夹具。"""
    legacy = sys.modules.get("research_pipeline.runtime.walk_forward_model_execution")
    if legacy is not None and name in legacy.__dict__:
        candidate = legacy.__dict__[name]
        if candidate is not default:
            return candidate
    return default


@contextmanager
def _sample_position_index(samples, budget):
    """查找引擎在所有 fold 消费期间常驻，按实际索引占用登记。"""
    budget.require_additional(len(samples) * 64, label="fold 样本查找索引")
    index_frame = pd.DataFrame(index=pd.Index(samples["sample_id"]))
    # 预先建立引擎，使后续查找及释放使用同一实际占用。
    index_frame.index.is_unique
    budget.reserve_frame(index_frame, label="fold 样本查找索引")
    try:
        yield index_frame.index
    finally:
        budget.release_frame(index_frame)


def _fit_fold_positions(samples, metadata, budget):
    """按冻结成员生成行位置，保留原样本顺序并把索引纳入常驻预算。"""
    positions = []
    with _sample_position_index(samples, budget) as sample_index:
        for fold in metadata["split_manifest"]["folds"]:
            roles = []
            for key in ("train_ids", "validation_ids"):
                budget.require_additional(
                    len(samples) * (1 + 3 * np.dtype(np.intp).itemsize),
                    label="fold 成员掩码与行索引",
                )
                found = sample_index.get_indexer_for(pd.Index(fold[key]).drop_duplicates())
                found = np.sort(found[found >= 0], kind="stable")
                frame = pd.DataFrame({"position": found})
                budget.reserve_frame(frame, label="fold 常驻行索引")
                roles.append(frame)
            positions.append(tuple(roles))
    return tuple(positions)


def _verify_fold_table(root, name, metadata, budget):
    paths = _table_paths(root, name)
    _verify_files(paths, name, metadata)


def _verify_files(paths, name, metadata, *, selected=None):
    try:
        verify_table_files(paths, name, metadata, selected=selected)
    except RuntimeIntegrityError as exc:
        raise ModelMainlineError(str(exc)) from exc


def _verified_fit_split_manifest(root, metadata, budget):
    """正式审计完整有界验收；fit只保留冻结fold/hash，不消费审计行。"""
    _verify_fold_table(root, "split_audit", metadata, budget)
    return _split_from_payload(metadata["split_manifest"], pd.DataFrame())


def _fold_reader(root, metadata, budget):
    from .model_fold_inputs import FoldInputReader

    active_verify = _resolve_legacy_hook("_verify_fold_table", _verify_fold_table)
    return FoldInputReader(root, metadata, budget, _table_paths, active_verify)


def _search_manifest(candidates: list[dict[str, object]], parameters: Mapping[str, object]):
    return build_search_manifest(
        search_id=_text(parameters, "search_id"),
        candidates=candidates,
        method="grid",
        max_trials=len(candidates),
        max_parallel=len(candidates),
        stopping_condition="complete_declared_candidate_universe",
        objective=_text(parameters, "objective"),
        direction=_text(parameters, "direction"),
        frozen_at=pd.Timestamp(_text(parameters, "search_frozen_at")).to_pydatetime(),
    )


def _search_payload(manifest: object) -> dict[str, object]:
    return {
        "search_id": manifest.search_id,
        "candidates": [
            {
                "candidate_id": item.candidate_id,
                "parameters": dict(item.parameters),
                "parameter_hash": item.parameter_hash,
            }
            for item in manifest.candidates
        ],
        "method": manifest.method,
        "max_trials": manifest.max_trials,
        "max_parallel": manifest.max_parallel,
        "stopping_condition": manifest.stopping_condition,
        "objective": manifest.objective,
        "direction": manifest.direction,
        "frozen_at": manifest.frozen_at.isoformat(),
        "stage": manifest.stage,
        "manifest_hash": manifest.manifest_hash,
    }


def _search_from_payload(payload: Mapping[str, object]):
    manifest = build_search_manifest(
        search_id=str(payload["search_id"]),
        candidates=[dict(item["parameters"]) for item in payload["candidates"]],
        method=str(payload["method"]),
        max_trials=int(payload["max_trials"]),
        max_parallel=int(payload["max_parallel"]),
        stopping_condition=str(payload["stopping_condition"]),
        objective=str(payload["objective"]),
        direction=str(payload["direction"]),
        frozen_at=datetime.fromisoformat(str(payload["frozen_at"])),
        stage=str(payload["stage"]),
    )
    if manifest.manifest_hash != payload["manifest_hash"]:
        raise ModelMainlineError("SearchManifest 工件发生漂移")
    return manifest


def _split_payload(split: SplitManifest) -> dict[str, object]:
    return {
        "method": split.method,
        "calendar_hash": split.calendar_hash,
        "manifest_hash": split.manifest_hash,
        "folds": [
            {
                "fold_id": fold.fold_id,
                "train_ids": list(fold.train_ids),
                "validation_ids": list(fold.validation_ids),
                "test_ids": list(fold.test_ids),
                "purged_ids": list(fold.purged_ids),
                "embargoed_ids": list(fold.embargoed_ids),
                "validation_range": list(fold.validation_range) if fold.validation_range else None,
                "test_range": list(fold.test_range) if fold.test_range else None,
            }
            for fold in split.folds
        ],
    }


def _split_from_payload(payload: Mapping[str, object], audit: pd.DataFrame) -> SplitManifest:
    folds = tuple(
        SplitFold(
            str(item["fold_id"]),
            tuple(item["train_ids"]),
            tuple(item["validation_ids"]),
            tuple(item["test_ids"]),
            tuple(item["purged_ids"]),
            tuple(item["embargoed_ids"]),
            tuple(item["validation_range"]) if item.get("validation_range") else None,
            tuple(item["test_range"]) if item.get("test_range") else None,
        )
        for item in payload["folds"]
    )
    split = SplitManifest(
        str(payload["method"]),
        folds,
        audit,
        str(payload["calendar_hash"]),
        str(payload["manifest_hash"]),
    )
    if _split_payload(split) != payload:
        raise ModelMainlineError("SplitManifest 工件发生漂移")
    return split


def _write_artifact(
    output_root: str | Path,
    tables: Mapping[str, pd.DataFrame],
    *,
    status: str,
    extra: Mapping[str, object],
) -> dict[str, object]:
    return _write_partitioned_artifact(
        output_root, partitioned_tables={}, tables=lambda: tables, status=status, extra=extra,
    )


def _write_partitioned_artifact(
    output_root: str | Path,
    *,
    partitioned_tables: Mapping[str, Iterable[pd.DataFrame | Path]],
    tables: Mapping[str, pd.DataFrame] | object,
    status: str,
    extra: Mapping[str, object],
    partition_order: Mapping[str, Mapping[tuple[str, str], int]] | None = None,
) -> dict[str, object]:
    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)
    table_hashes: dict[str, str] = {}
    table_hash_modes: dict[str, str] = {}
    table_partitions: dict[str, list[dict[str, object]]] = {}
    row_counts: dict[str, int] = {}
    for name, frames in sorted(partitioned_tables.items()):
        directory = root / name
        directory.mkdir(parents=True, exist_ok=True)
        descriptors: list[dict[str, object]] = []
        row_count = 0
        for index, frame in enumerate(frames):
            if partition_order is not None and name in partition_order:
                index = partition_order[name][
                    (str(frame["candidate_id"].iloc[0]), str(frame["fold_id"].iloc[0]))
                ]
            target = directory / f"part-{index:05d}.parquet"
            with stage("encode"):
                if isinstance(frame, Path):
                    shutil.copyfile(frame, target)
                else:
                    frame.to_parquet(target, index=False)
            descriptor = parquet_descriptor(target, produced=True)
            row_count += descriptor["row_count"]
            if isinstance(frame, Path):
                descriptors.append(descriptor)
                continue
            for field in ("fold_id", "fold_role"):
                if field in frame:
                    values = frame[field].unique()
                    if len(values) != 1:
                        raise ModelMainlineError(f"模型分区必须只包含一个 {field}")
                    descriptor[field] = str(values[0])
            descriptors.append(descriptor)
        descriptors.sort(key=lambda item: item["path"])
        table_partitions[name] = descriptors
        if not descriptors:
            raise ModelMainlineError(f"模型 Runtime 分区表为空: {name}")
        row_counts[name] = row_count
        table_hashes[name] = typed_canonical_hash(descriptors)
        table_hash_modes[name] = PARQUET_FILES
    for name, frame in sorted(tables().items()):
        directory = root / name
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / "part-00000.parquet"
        options = {}
        if name in ("samples", "prediction_samples"):
            options["row_group_size"] = min(8192, max(64, len(frame) // 32))
        with stage("encode"):
            frame.to_parquet(target, index=False, **options)
        row_counts[name] = len(frame)
        if audit_table(name, len(frame)):
            with stage("row_hash"):
                table_hashes[name] = typed_canonical_hash_streamed(_records(frame))
            table_hash_modes[name] = AUDIT_RECORDS
        else:
            item = parquet_descriptor(target, produced=True)
            for field in ("fold_id", "fold_role"):
                if field in frame and len(frame) and frame[field].nunique(dropna=False) == 1:
                    item[field] = str(frame[field].iloc[0])
            table_partitions[name] = [item]
            table_hashes[name] = typed_canonical_hash(table_partitions[name])
            table_hash_modes[name] = PARQUET_FILES
    payload = {
        "contract_version": WALK_FORWARD_MODEL_VERSION,
        **dict(extra),
        "status": status,
        "row_counts": row_counts,
        "table_hashes": table_hashes,
        "table_hash_modes": table_hash_modes,
        "table_partitions": table_partitions,
    }
    payload["artifact_hash"] = typed_canonical_hash(payload)
    (root / "artifact-metadata.json").write_text(
        canonical_json(payload),
        encoding="utf-8",
    )
    return payload


def _read_artifact_metadata(
    root: str | Path,
    *,
    require_model_contract: bool = True,
) -> dict[str, object]:
    try:
        metadata = json.loads(
            (Path(root) / "artifact-metadata.json").read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError) as exc:
        raise ModelMainlineError("模型 Runtime 输入元数据不可读") from exc
    versions = {WALK_FORWARD_MODEL_VERSION}
    if not require_model_contract:
        versions.add("project-causal-daily-v2")
    if metadata.get("contract_version") not in versions:
        raise ModelMainlineError("模型 Runtime 输入合同版本不受支持")
    payload = {key: value for key, value in metadata.items() if key != "artifact_hash"}
    if metadata.get("artifact_hash") != typed_canonical_hash(payload):
        raise ModelMainlineError("模型 Runtime 输入元数据身份发生漂移")
    for name, rows in metadata["row_counts"].items():
        mode = AUDIT_RECORDS if audit_table(name, rows) else PARQUET_FILES
        if metadata.get("table_hash_modes", {}).get(name) != mode:
            raise ModelMainlineError(f"模型 Runtime 输入表身份模式不受支持: {name}")
        if mode == PARQUET_FILES and not metadata.get("table_partitions", {}).get(name):
            raise ModelMainlineError(f"模型 Runtime 输入缺少分区描述: {name}")
    return metadata


def _table_paths(root: str | Path, name: str) -> tuple[Path, ...]:
    paths = tuple(sorted((Path(root) / name).glob("*.parquet")))
    if not paths:
        raise ModelMainlineError(f"模型 Runtime 输入缺少表: {name}")
    return paths


@timed("load")
def _load_table(
    root: str | Path,
    name: str,
    *,
    frame_budget: PandasFrameBudget,
    columns: tuple[str, ...] | None = None,
) -> tuple[pd.DataFrame, Mapping[str, object]]:
    paths = _table_paths(root, name)
    metadata = _read_artifact_metadata(
        root, require_model_contract=name not in {"features", "labels"},
    )
    if columns is not None:
        return _load_projected_table(paths, name, metadata, columns, frame_budget), metadata
    _verify_files(paths, name, metadata)
    try:
        frame_budget.require_parquet_materialization(paths, label=f"模型表 {name}")
        frame = frame_budget.collect_arrow_batches(
            (batch for path in paths
             for batch in pq.ParquetFile(path).iter_batches(batch_size=65_536)),
            label=f"模型表 {name}",
        )
    except (OSError, PandasFrameBudgetError) as exc:
        raise ModelMainlineError(str(exc)) from exc
    if len(frame) != metadata["row_counts"][name]:
        raise ModelMainlineError(f"模型 Runtime 输入表行数发生漂移: {name}")
    if metadata["table_hash_modes"][name] == AUDIT_RECORDS:
        if typed_canonical_hash_streamed(_records(frame)) != metadata["table_hashes"][name]:
            raise ModelMainlineError(f"模型 Runtime 输入表发生漂移: {name}")
    else:
        offset = 0
        for item in metadata["table_partitions"][name]:
            end = offset + item["row_count"]
            for field in ("fold_id", "fold_role"):
                if field in item and set(frame[field].iloc[offset:end].astype(str)) != {item[field]}:
                    raise ModelMainlineError(f"模型 Runtime 分区 {field} 发生漂移")
            offset = end
    return frame, metadata


@timed("load")
def _load_projected_table(
    paths: tuple[Path, ...],
    name: str,
    metadata: Mapping[str, object],
    columns: tuple[str, ...],
    frame_budget: PandasFrameBudget,
    batch_consumer=None,
) -> pd.DataFrame:
    """整文件验收后只解码所需列。"""
    if metadata["table_hash_modes"][name] != PARQUET_FILES:
        raise ModelMainlineError("审计表必须完整读取")
    _verify_files(paths, name, metadata)
    frames = []
    total_rows = 0
    try:
        if batch_consumer is None:
            frame_budget.require_parquet_materialization(
                paths, label=f"模型投影表 {name}", columns=columns,
            )
        for path in paths:
            for batch in pq.ParquetFile(path).iter_batches(batch_size=8192, columns=list(columns)):
                projected = frame_budget.collect_arrow_batches(
                    (batch,), label=f"模型投影批 {name}/{path.name}",
                )
                total_rows += len(projected)
                if batch_consumer is None:
                    frames.append(projected)
                else:
                    try:
                        with stage("bucket_write"):
                            batch_consumer(projected)
                    finally:
                        frame_budget.release_frame(projected)
        if total_rows != metadata["row_counts"][name]:
            raise ModelMainlineError(f"模型 Runtime 输入表行数发生漂移: {name}")
        if batch_consumer is None:
            return frame_budget.concat_reserved_frames(frames, label=f"模型投影表 {name}")
    except (OSError, ValueError, pa.ArrowException, PandasFrameBudgetError) as exc:
        raise ModelMainlineError(str(exc)) from exc


def _records(frame: pd.DataFrame) -> Iterable[dict[str, object]]:
    """逐行保持原 records 编码，不复制整表对象树。"""
    columns = list(frame.columns)
    for values in frame.itertuples(index=False, name=None):
        row = {}
        for key, value in zip(columns, values):
            value_type = type(value)
            if value_type is float:
                row[key] = None if value != value else value
                continue
            if value is None or value_type in (str, int, bool):
                row[key] = value
                continue
            if isinstance(value, np.ndarray):
                value = value.tolist()
            if isinstance(value, (list, tuple)):
                value = [None if isinstance(item, (float, np.floating)) and np.isnan(item) else item for item in value]
            elif value is None or (not isinstance(value, (list, tuple, dict)) and pd.isna(value)):
                value = None
            elif isinstance(value, pd.Timestamp) or hasattr(value, "isoformat"):
                value = value.isoformat()
            elif isinstance(value, np.generic):
                value = value.item()
            row[key] = value
        yield row


def _candidates(parameters: Mapping[str, object]) -> list[dict[str, object]]:
    try:
        raw = [json.loads(str(value)) for value in parameters["candidate_jsons"]]
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise ModelMainlineError("candidate_jsons 必须是规范 JSON 对象列表") from exc
    return normalize_candidates(raw)


def _text(parameters: Mapping[str, object], field: str) -> str:
    value = parameters.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ModelMainlineError(f"{field} 必须是非空字符串")
    return value.strip()


def _hash(parameters: Mapping[str, object], field: str) -> str:
    value = _text(parameters, field)
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ModelMainlineError(f"{field} 必须是 sha256")
    return value


def _boolean(parameters: Mapping[str, object], field: str) -> bool:
    value = parameters.get(field)
    if type(value) is not bool:
        raise ModelMainlineError(f"{field} 必须是布尔值")
    return value


def _optional_positive_int(parameters: Mapping[str, object], field: str) -> int | None:
    value = int(parameters[field])
    if value < 0:
        raise ModelMainlineError(f"{field} 不能为负")
    return None if value == 0 else value
