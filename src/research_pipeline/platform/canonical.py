"""研究计划与治理身份使用的版本化 canonical codec。"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
import hashlib
import json
import math

from .errors import CanonicalEncodingError


CANONICAL_JSON_V1_VERSION = "canonical-json-v1"
TYPED_CANONICAL_V1_VERSION = "canonical-codec-v2-v1"


def canonical_json(value: object) -> str:
    """保持历史计划/快照口径的稳定 JSON，不额外注入版本字段。"""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def fingerprint(value: object) -> str:
    """按 canonical JSON v1 计算 sha256。"""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def typed_canonical_bytes(value: object) -> bytes:
    """按带类型标签的治理 codec 编码，拒绝歧义输入。"""
    payload = {
        "codec_version": TYPED_CANONICAL_V1_VERSION,
        "value": _typed_canonical_value(value),
    }
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def typed_canonical_hash(value: object) -> str:
    """按带类型标签的治理 codec 计算 sha256。"""
    return _typed_canonical_digest(value, allow_iterators=False)


def typed_canonical_hash_streamed(value: object) -> str:
    """按同一治理编码逐段摘要，允许列表字段用一次性迭代器交付。"""
    return _typed_canonical_digest(value, allow_iterators=True)


def _typed_canonical_digest(value: object, *, allow_iterators: bool) -> str:
    digest = hashlib.sha256()
    digest.update(b'{"codec_version":')
    digest.update(canonical_json(TYPED_CANONICAL_V1_VERSION).encode("utf-8"))
    digest.update(b',"value":')
    for part in _TypedCanonicalEncoder(allow_iterators=allow_iterators).parts(value):
        digest.update(part.encode("utf-8"))
    digest.update(b"}")
    return digest.hexdigest()


# 快路径和单次来源快照均有固定上限，不随行数或不同来源数增长。
_SCALAR_BATCH_MAX_ITEMS = 256
_SCALAR_BATCH_MAX_CHARACTERS = 16384
_SCALAR_MAPPING_MAX_ITEMS = 64
_WIDE_SCALAR_MAPPING_MAX_ITEMS = 256
_WIDE_SCALAR_BUFFER_MAX_CHARACTERS = 16384
_COMPACT_MAX_NODES = 256
_COMPACT_MAX_CHARACTERS = 65536
_STRING_TOKEN_PREFIX_LENGTH = len('{"type":"str","value":')
_SOURCE_CACHE_MAX_CHARACTERS = 65536
_SCALAR_TOKEN_CACHE_MAX_ITEMS = 2048
_SCALAR_TOKEN_MAX_CHARACTERS = 256
_SCALAR_TOKEN_MAX_INTEGER_BITS = 256


def _typed_canonical_parts(value: object) -> Iterator[str]:
    yield from _TypedCanonicalEncoder().parts(value)


class _TypedCanonicalEncoder:
    """一次编码内有界复用标量 token 与最近一个来源列表。"""

    def __init__(self, *, allow_iterators: bool = True) -> None:
        self._allow_iterators = allow_iterators
        self._root_pending = True
        self._source_snapshot: tuple[str, ...] | None = None
        self._source_part: str | None = None
        self._scalar_tokens: dict[tuple[type, str | int], str] = {}
        self._wide_keys = None
        self._wide_prefixes = ()

    def parts(self, value: object) -> Iterator[str]:
        root = self._root_pending
        self._root_pending = False
        if isinstance(value, Mapping):
            if any(not isinstance(key, str) for key in value):
                raise CanonicalEncodingError("canonical payload 的 mapping key 必须是字符串")
            if len(value) <= _SCALAR_MAPPING_MAX_ITEMS and all(
                _scalar_or_scalar_sequence(item) for item in value.values()
            ):
                yield self._mapping_part(value)
                return
            if (_SCALAR_MAPPING_MAX_ITEMS < len(value) <= _WIDE_SCALAR_MAPPING_MAX_ITEMS
                    and all(_bounded_plain_scalar(item) for item in value.values())
                    and all(type(key) is str and len(key) <= _SCALAR_TOKEN_MAX_CHARACTERS
                            for key in value)):
                yield from self._wide_scalar_mapping_parts(value)
                return
            # 独立小对象沿单次 JSON 快路径；集合内的嵌套记录复用标量 token。
            if root and len(value) <= _SCALAR_MAPPING_MAX_ITEMS and all(
                _scalar_or_scalar_sequence(item) or (
                    isinstance(item, Mapping) and len(item) <= _SCALAR_MAPPING_MAX_ITEMS
                    and all(_scalar_or_scalar_sequence(child) for child in item.values())
                ) for item in value.values()
            ):
                yield canonical_json(_typed_canonical_value(value))
                return
            compact = self._bounded_container_part(value)
            if compact is not None:
                yield compact
                return
            yield '{"type":"object","value":{'
            for position, key in enumerate(sorted(value)):
                if position:
                    yield ","
                yield self._key_part(key)
                yield ":"
                yield from self.parts(value[key])
            yield "}}"
        elif isinstance(value, (list, tuple)) and _scalar_or_scalar_sequence(value):
            yield self._sequence_part(value)
        elif isinstance(value, (list, tuple)) or (self._allow_iterators and isinstance(value, Iterator)):
            compact = self._bounded_container_part(value)
            if compact is not None:
                yield compact
                return
            yield '{"type":"list","value":['
            for position, item in enumerate(value):
                if position:
                    yield ","
                yield from self.parts(item)
            yield "]}"
        else:
            yield self._scalar_part(value)

    def _key_part(self, key: str) -> str:
        if type(key) is str and len(key) <= _SCALAR_TOKEN_MAX_CHARACTERS:
            return self._scalar_part(key)[_STRING_TOKEN_PREFIX_LENGTH:-1]
        return canonical_json(key)

    def _wide_scalar_mapping_parts(self, value: Mapping) -> Iterator[str]:
        """宽标量行按固定字符额度交付，复用原有键与标量类型编码。"""
        buffer = ['{"type":"object","value":{']
        characters = len(buffer[0])
        keys = tuple(value)
        if keys != self._wide_keys:
            self._wide_keys = keys
            self._wide_prefixes = tuple(
                (key, ("," if position else "") + canonical_json(key) + ":")
                for position, key in enumerate(sorted(keys))
            )
        for key, prefix in self._wide_prefixes:
            token = prefix + self._scalar_part(value[key])
            if characters + len(token) > _WIDE_SCALAR_BUFFER_MAX_CHARACTERS:
                yield "".join(buffer)
                buffer = []
                characters = 0
            buffer.append(token)
            characters += len(token)
        if characters + 2 > _WIDE_SCALAR_BUFFER_MAX_CHARACTERS:
            yield "".join(buffer)
            buffer = []
        buffer.append("}}")
        yield "".join(buffer)

    def _bounded_container_part(self, value: object) -> str | None:
        """小嵌套结构共用一个有界缓冲；大集合和惰性来源仍逐段交付。"""
        if type(value) not in (dict, list, tuple) and not isinstance(value, Mapping):
            return None
        if len(value) > _SCALAR_MAPPING_MAX_ITEMS:
            return None
        fragments: list[str] = []
        # 所有嵌套层共用额度，缓冲不随深度或行数增大。
        budget = [_COMPACT_MAX_NODES, _COMPACT_MAX_CHARACTERS]
        if self._append_compact(value, fragments, budget):
            return "".join(fragments)
        return None

    def _append_compact(self, value: object, fragments: list[str], budget: list[int]) -> bool:
        budget[0] -= 1
        if budget[0] < 0:
            return False
        value_type = type(value)
        if value is None or value_type in (bool, int, float, str):
            part = self._scalar_part(value)
            fragments.append(part)
            budget[1] -= len(part)
        else:
            mapping = value_type is dict or isinstance(value, Mapping)
            if not mapping and not isinstance(value, (list, tuple)):
                return False
            if len(value) > _SCALAR_MAPPING_MAX_ITEMS:
                return False
            if mapping and any(not isinstance(key, str) for key in value):
                raise CanonicalEncodingError("canonical payload 的 mapping key 必须是字符串")
            part = '{"type":"object","value":{' if mapping else '{"type":"list","value":['
            fragments.append(part)
            budget[1] -= len(part) + 2
            for position, key in enumerate(sorted(value) if mapping else range(len(value))):
                prefix = ("," if position else "") + (self._key_part(key) + ":" if mapping else "")
                fragments.append(prefix)
                budget[1] -= len(prefix)
                if budget[1] < 0 or not self._append_compact(value[key], fragments, budget):
                    return False
            fragments.append("}}" if mapping else "]}")
        return budget[1] >= 0

    def _sequence_part(self, value: list | tuple) -> str:
        if not value or not all(type(item) is str for item in value):
            return '{"type":"list","value":[' + ",".join(
                self._scalar_part(item) for item in value
            ) + "]}"
        snapshot = tuple(value)
        if snapshot == self._source_snapshot:
            return self._source_part
        part = canonical_json(_typed_canonical_value(value))
        if len(part) <= _SOURCE_CACHE_MAX_CHARACTERS:
            self._source_snapshot = snapshot
            self._source_part = part
        return part

    def _scalar_part(self, value: object) -> str:
        value_type = type(value)
        if value is None:
            return '{"type":"null"}'
        if value_type is bool:
            return '{"type":"bool","value":true}' if value else '{"type":"bool","value":false}'
        if value_type is float:
            if not math.isfinite(value):
                raise CanonicalEncodingError("canonical payload 不接受 NaN 或 Inf")
            return '{"type":"float","value":"' + value.hex() + '"}'
        cacheable = (
            value_type is str and len(value) <= _SCALAR_TOKEN_MAX_CHARACTERS
        ) or (
            value_type is int and value.bit_length() <= _SCALAR_TOKEN_MAX_INTEGER_BITS
        )
        if not cacheable:
            return canonical_json(_typed_canonical_value(value))
        # 精确类型防止 bool 与 int 合并；浮点始终保留原编码中的正负零。
        key = (value_type, value)
        token = self._scalar_tokens.get(key)
        if token is None:
            token = canonical_json(_typed_canonical_value(value))
            if len(self._scalar_tokens) >= _SCALAR_TOKEN_CACHE_MAX_ITEMS:
                self._scalar_tokens.clear()
            self._scalar_tokens[key] = token
        return token

    def _mapping_part(self, value: Mapping) -> str:
        # 连续标量字段仍一次 JSON 编码，来源列表直接拼入已核对的 typed 字节。
        groups: list[dict | tuple[str, str]] = []
        scalars: dict[str, object] = {}
        for key in sorted(value):
            item = value[key]
            if isinstance(item, (list, tuple)):
                if scalars:
                    groups.append(scalars)
                    scalars = {}
                groups.append((key, self._sequence_part(item)))
            else:
                scalars[key] = _typed_canonical_value(item)
        if not groups:
            return canonical_json({"type": "object", "value": scalars})
        if scalars:
            groups.append(scalars)
        fragments = [
            canonical_json(group)[1:-1] if isinstance(group, dict)
            else canonical_json(group[0]) + ":" + group[1]
            for group in groups
        ]
        return '{"type":"object","value":{' + ",".join(fragments) + "}}"


def _scalar_or_scalar_sequence(value: object) -> bool:
    """只把有界标量集合合为一段，不消费一次性迭代器。"""
    scalar_types = (bool, int, float, str)
    if value is None or isinstance(value, scalar_types):
        return True
    if not isinstance(value, (list, tuple)) or len(value) > _SCALAR_BATCH_MAX_ITEMS:
        return False
    characters = 0
    for item in value:
        if item is not None and not isinstance(item, scalar_types):
            return False
        if isinstance(item, str):
            characters += len(item)
            if characters > _SCALAR_BATCH_MAX_CHARACTERS:
                return False
    return True


def _bounded_plain_scalar(value: object) -> bool:
    """只纳入已有token上限内的原生标量，其他类型保留原路径。"""
    if value is None or type(value) in (bool, float):
        return True
    if type(value) is str:
        return len(value) <= _SCALAR_TOKEN_MAX_CHARACTERS
    return type(value) is int and value.bit_length() <= _SCALAR_TOKEN_MAX_INTEGER_BITS



def _typed_canonical_value(value: object) -> object:
    if value is None:
        return {"type": "null"}
    if isinstance(value, bool):
        return {"type": "bool", "value": value}
    if isinstance(value, int):
        return {"type": "int", "value": str(value)}
    if isinstance(value, float):
        if not math.isfinite(value):
            raise CanonicalEncodingError("canonical payload 不接受 NaN 或 Inf")
        return {"type": "float", "value": value.hex()}
    if isinstance(value, str):
        return {"type": "str", "value": value}
    if isinstance(value, (list, tuple)):
        return {
            "type": "list",
            "value": [_typed_canonical_value(item) for item in value],
        }
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise CanonicalEncodingError(
                "canonical payload 的 mapping key 必须是字符串"
            )
        return {
            "type": "object",
            "value": {
                key: _typed_canonical_value(value[key]) for key in sorted(value)
            },
        }
    raise CanonicalEncodingError(
        f"canonical payload 不支持类型: {type(value).__name__}"
    )


def load_yaml_text(text: str) -> object:
    """优先走 JSON 快路径，再回退到 LibYAML CSafeLoader，降低大型研究包解析耗时。"""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        import yaml

        return yaml.load(text, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))


def dump_yaml_text(value: object) -> str:
    """优先使用 LibYAML CSafeDumper 序列化 YAML，保持与 safe_dump 语义一致。"""
    import yaml

    return yaml.dump(
        value,
        Dumper=getattr(yaml, "CSafeDumper", yaml.SafeDumper),
        allow_unicode=True,
        sort_keys=False,
    )


__all__ = [
    "CANONICAL_JSON_V1_VERSION",
    "TYPED_CANONICAL_V1_VERSION",
    "canonical_json",
    "dump_yaml_text",
    "fingerprint",
    "load_yaml_text",
    "typed_canonical_bytes",
    "typed_canonical_hash",
]
