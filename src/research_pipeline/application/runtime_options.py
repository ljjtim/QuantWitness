"""正式运行的资源、输入及复用选项。"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields
from pathlib import Path


_SOURCE_FIELDS = frozenset({"source_db", "input_snapshot_manifest"})
_BOOLEAN_FIELDS = frozenset({"persist_inputs", "no_temp_limit", "no_node_timeout"})
_INTEGER_FIELDS = frozenset({
    "workers", "resource_memory_bytes", "resource_cpu_slots",
    "resource_scratch_bytes", "resource_process_slots",
})
_FLOAT_FIELDS = frozenset({"resource_timeout_seconds", "resource_stale_seconds"})
_REPEATED_FIELDS = frozenset({"reuse_run_root", "require_reused_node", "source_db"})
_MODES = frozenset({"deterministic_serial", "bounded_parallel", "partitioned_batch"})


@dataclass(frozen=True)
class RuntimeOptions:
    mode: str = "deterministic_serial"
    workers: int | None = None
    no_temp_limit: bool = False
    no_node_timeout: bool = False
    resource_state_dir: str | Path | None = None
    resource_memory_bytes: int | None = None
    resource_cpu_slots: int | None = None
    resource_scratch_bytes: int | None = None
    resource_process_slots: int | None = None
    resource_timeout_seconds: float | None = None
    resource_stale_seconds: float = 30.0
    persist_inputs: bool = False
    reuse_run_root: tuple[str | Path, ...] = ()
    require_reused_node: tuple[str, ...] = ()
    reuse_failed_run_root: str | Path | None = None
    minute_data_root: str | Path | None = None
    source_db: tuple[str, ...] = ()
    input_snapshot_manifest: str | Path | None = None

    @classmethod
    def from_mapping(
        cls, mapping: Mapping[str, object], *, allow_source_override: bool = False,
    ) -> RuntimeOptions:
        """规范化程序传入的选项，默认拒绝替换已绑定来源。"""
        names = {field.name for field in fields(cls)}
        allowed = names if allow_source_override else names - _SOURCE_FIELDS
        if set(mapping) - allowed:
            raise ValueError("runtime_options 含非运行参数或覆盖冻结来源")
        values = {}
        for name, value in mapping.items():
            if value is None:
                continue
            if name in _BOOLEAN_FIELDS:
                if not isinstance(value, bool):
                    raise ValueError(f"{name} 必须为布尔值")
            elif name in _INTEGER_FIELDS:
                value = int(str(value))
            elif name in _FLOAT_FIELDS:
                value = float(str(value))
            elif name in _REPEATED_FIELDS:
                items = value if isinstance(value, list) else (value,)
                value = tuple(map(str, items))
            else:
                value = str(value)
            values[name] = value
        options = cls(**values)
        if options.mode not in _MODES:
            raise ValueError("未知正式执行模式")
        if options.workers is not None and options.workers < 1:
            raise ValueError("workers 必须是正整数")
        return options

    @classmethod
    def from_namespace(cls, args) -> RuntimeOptions:
        """提取已由入口解析的值，保留正式运行已有的参数校验时机。"""
        if isinstance(args, cls):
            return args
        values = {}
        for field in fields(cls):
            value = getattr(args, field.name, field.default)
            if field.name in _REPEATED_FIELDS:
                value = tuple(value or ())
            elif field.name in _BOOLEAN_FIELDS:
                if value is None:
                    value = field.default
                if not isinstance(value, bool):
                    raise ValueError(f"{field.name} 必须为布尔值")
            values[field.name] = value
        return cls(**values)

    def to_dict(self) -> dict[str, object]:
        """生成可用于 Namespace 和 JSON 的选项，列表独立于冻结对象。"""
        result = {field.name: getattr(self, field.name) for field in fields(self)}
        for name in _REPEATED_FIELDS:
            result[name] = list(result[name])
        return result
