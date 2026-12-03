"""有界嵌套编码保持字节、拒绝输入和惰性来源合同。"""
from __future__ import annotations

from decimal import Decimal
import hashlib
import random
import tracemalloc
from types import MappingProxyType

import pytest

from research_pipeline.platform import canonical as codec
from research_pipeline.platform.errors import CanonicalEncodingError


def _streamed_bytes(value):
    return (
        '{"codec_version":' + codec.canonical_json(codec.TYPED_CANONICAL_V1_VERSION)
        + ',"value":' + "".join(codec._typed_canonical_parts(value)) + "}"
    ).encode("utf-8")


class _Integer(int):
    pass


class _Float(float):
    pass


class _String(str):
    pass


@pytest.mark.parametrize("value", [
    {"nested": {"values": [None, True, False, 1, 0, -1, -0.0, 0.0]}},
    {"keys": {"": "", '引号"\\\n': '中文\t\r\b\f\x00😀'}},
    {"numbers": [{"value": item} for item in [5e-324, 1e308, -1.25, 10 ** 100]]},
    {"nested": ({"empty": {}}, [], ())},
    {"nested": MappingProxyType({"key": "值", "items": [1, True, -0.0]})},
    {"nested": {"subclasses": [_Integer(1), _Float(-0.0), _String("中文")]}},
    {"nested": {"long": "长" * (codec._COMPACT_MAX_CHARACTERS + 1)}},
    {"nested": {str(index): {"value": index} for index in range(65)}},
    {"nested": [[index] * 64 for index in range(64)]},
])
def test_compact_and_fallback_paths_preserve_typed_bytes(value):
    expected = codec.typed_canonical_bytes(value)
    assert _streamed_bytes(value) == expected
    expected_hash = hashlib.sha256(expected).hexdigest()
    assert codec.typed_canonical_hash(value) == expected_hash
    assert codec.typed_canonical_hash_streamed(value) == expected_hash


def test_small_nested_record_is_one_bounded_part():
    row = {"parameters": {"revision": 1, "code": "000001.XSHE"},
           "sources": ["甲", "乙"], "flags": (True, None, -0.0)}
    parts = list(codec._typed_canonical_parts(row))
    assert parts == [codec.canonical_json(codec._typed_canonical_value(row))]
    assert len(parts[0]) <= codec._COMPACT_MAX_CHARACTERS


@pytest.mark.parametrize("value", [
    [[0] * 64 for _ in range(64)],
    {"nested": "长" * (codec._COMPACT_MAX_CHARACTERS + 1)},
    list(range(65)),
])
def test_compact_budget_falls_back_without_changing_bytes(value):
    assert codec._TypedCanonicalEncoder()._bounded_container_part(value) is None
    assert _streamed_bytes(value) == codec.typed_canonical_bytes(value)


def test_nested_key_and_scalar_tokens_reuse_one_call_cache(monkeypatch):
    row = {"parameters": {"revision": 1, "instrument_id": "000001.XSHE"},
           "sources": ["甲", "乙"]}
    expected = hashlib.sha256(codec.typed_canonical_bytes([row] * 128)).hexdigest()
    original = codec.canonical_json
    calls = []

    def observe(value):
        calls.append(value)
        return original(value)

    monkeypatch.setattr(codec, "canonical_json", observe)
    for expected_count in (1, 2):
        assert codec.typed_canonical_hash_streamed(iter([row] * 128)) == expected
        for value in ("parameters", "revision", "instrument_id", "000001.XSHE", "甲", "乙"):
            assert calls.count({"type": "str", "value": value}) == expected_count
        assert calls.count({"type": "int", "value": "1"}) == expected_count


def test_key_tokens_keep_json_escaping_and_fixed_cache_bounds():
    encoder = codec._TypedCanonicalEncoder()
    for index in range(codec._SCALAR_TOKEN_CACHE_MAX_ITEMS + 10):
        key = f'键"\\\n{index}'
        assert encoder._key_part(key) == codec.canonical_json(key)
        assert len(encoder._scalar_tokens) <= codec._SCALAR_TOKEN_CACHE_MAX_ITEMS
    before = dict(encoder._scalar_tokens)
    key = "长" * (codec._SCALAR_TOKEN_MAX_CHARACTERS + 1)
    assert encoder._key_part(key) == codec.canonical_json(key)
    assert encoder._scalar_tokens == before
    assert codec._TypedCanonicalEncoder()._scalar_tokens == {}


def test_reused_nested_row_observes_mutations_without_iterator_read_ahead():
    row = {"parameters": {"revision": 0}, "sources": ["甲", "乙"]}
    consumed = []

    def rows():
        for revision in range(3):
            consumed.append(revision)
            row["parameters"]["revision"] = revision
            row["sources"][0] = str(revision)
            yield row

    parts = codec._typed_canonical_parts(rows())
    assert next(parts) == '{"type":"list","value":['
    assert consumed == []
    assert next(parts) == codec.canonical_json(codec._typed_canonical_value(
        {"parameters": {"revision": 0}, "sources": ["0", "乙"]},
    ))
    assert consumed == [0]
    assert next(parts) == ","
    assert consumed == [0, 1]
    assert next(parts) == codec.canonical_json(codec._typed_canonical_value(
        {"parameters": {"revision": 1}, "sources": ["1", "乙"]},
    ))
    parts.close()
    assert consumed == [0, 1]


def test_nested_iterator_is_not_probed_by_compact_encoding():
    consumed = []

    def rows():
        consumed.append(0)
        yield {"nested": {"revision": 1}}
        consumed.append(1)
        yield {"nested": {"revision": 2}}

    source = rows()
    payload = {"rows": source}
    assert codec._TypedCanonicalEncoder()._bounded_container_part(payload) is None
    assert consumed == []
    with pytest.raises(CanonicalEncodingError, match="不支持类型: generator"):
        codec.typed_canonical_hash(payload)
    assert consumed == []
    parts = codec._typed_canonical_parts(payload)
    assert next(parts) == '{"type":"object","value":{'
    assert next(parts) == '"rows"'
    assert next(parts) == ":"
    assert next(parts) == '{"type":"list","value":['
    assert consumed == []
    assert next(parts) == codec.canonical_json(codec._typed_canonical_value(
        {"nested": {"revision": 1}},
    ))
    parts.close()
    assert consumed == [0]


@pytest.mark.parametrize("value", [
    {"nested": {"value": float("nan")}},
    {"nested": {"value": float("inf")}},
    {"nested": {"value": -float("inf")}},
    {"nested": {"value": Decimal("0.1")}},
    {"nested": {"value": object()}},
    {"nested": {"value": {1, 2}}},
    {"nested": {1: "非法键", "a": float("nan")}},
    {1: "非法键", "a": {"value": float("nan")}},
    {"a": {"value": float("nan")}, "z": {1: "非法键"}},
])
def test_nested_rejections_keep_exception_type_and_message(value):
    with pytest.raises(CanonicalEncodingError) as expected:
        codec.typed_canonical_bytes(value)
    for encode in (codec.typed_canonical_hash, codec.typed_canonical_hash_streamed):
        with pytest.raises(type(expected.value)) as actual:
            encode(value)
        assert str(actual.value) == str(expected.value)


def test_seeded_nested_values_match_eager_codec():
    rng = random.Random(20261027)
    leaves = [None, True, False, 1, -1, 0.0, -0.0, 5e-324, 1e308, '中文"\\\n', ""]

    def value(depth):
        if depth == 0 or rng.randrange(4) == 0:
            return rng.choice(leaves)
        if rng.randrange(2):
            return [value(depth - 1) for _ in range(rng.randrange(5))]
        return {f'键"{index}': value(depth - 1) for index in range(rng.randrange(5))}

    for _ in range(100):
        payload = value(5)
        assert _streamed_bytes(payload) == codec.typed_canonical_bytes(payload)


@pytest.mark.parametrize("count", [256, 8192])
def test_nested_stream_encoding_memory_is_bounded(count):
    def rows():
        for index in range(count):
            yield {"parameters": {"revision": index, "instrument_id": f"{index:06d}.XSHE"},
                   "sources": ["甲", "乙"], "flags": [True, None, -0.0]}

    tracemalloc.start()
    try:
        codec.typed_canonical_hash_streamed(rows())
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 2 * 1024 * 1024


def test_standalone_nested_rule_keeps_single_json_fast_path(monkeypatch):
    rule = {"instrument_id": "000001.XSHE", "revision": 1, "source_ids": ["甲"],
            "parameters": {"price_scale": 2, "supported": True}, "unsupported_reason": None}
    expected = hashlib.sha256(codec.typed_canonical_bytes(rule)).hexdigest()
    original = codec.canonical_json
    calls = []

    def observe(value):
        calls.append(value)
        return original(value)

    monkeypatch.setattr(codec, "canonical_json", observe)
    assert codec.typed_canonical_hash(rule) == expected
    assert len(calls) == 2
    assert calls[-1] == codec._typed_canonical_value(rule)


@pytest.mark.parametrize("freeze", ["package", "operator", "custom"])
def test_frozen_parameter_mappings_use_same_compact_path_as_dict(freeze, monkeypatch):
    from collections.abc import Mapping
    from research_pipeline.packages.models import _freeze
    from research_pipeline.platform.operator_contracts import _freeze_json

    payload = {"parameters": {"revision": 1, "instrument_id": "000001.XSHE"},
               "sources": ["甲", "乙"], "flags": [True, 1, -0.0, 0.0, None]}

    class FrozenParameterMapping(Mapping):
        def __init__(self, value):
            self._values = _freeze(value)

        def __getitem__(self, key):
            return self._values[key]

        def __iter__(self):
            return iter(self._values)

        def __len__(self):
            return len(self._values)

    frozen = (_freeze(payload) if freeze == "package" else
              _freeze_json(payload, "parameters") if freeze == "operator" else
              FrozenParameterMapping(payload))
    assert isinstance(frozen, Mapping)
    assert not isinstance(frozen, dict)
    expected = codec.canonical_json(codec._typed_canonical_value(payload))
    assert codec._TypedCanonicalEncoder()._bounded_container_part(frozen) == expected
    assert codec._TypedCanonicalEncoder()._bounded_container_part(frozen) == codec._TypedCanonicalEncoder()._bounded_container_part(payload)
    expected_bytes = codec.typed_canonical_bytes(payload)
    assert codec.typed_canonical_bytes(frozen) == expected_bytes
    assert codec.typed_canonical_hash(frozen) == codec.typed_canonical_hash(payload)

    original = codec._typed_canonical_value

    def reject_mapping_tree(value):
        if isinstance(value, Mapping):
            raise AssertionError("集合内冻结 Mapping 应走 compact，不构建 typed 中间树")
        return original(value)

    monkeypatch.setattr(codec, "_typed_canonical_value", reject_mapping_tree)
    parts = codec._typed_canonical_parts(iter([frozen]))
    assert next(parts) == '{"type":"list","value":['
    assert next(parts) == expected
    assert next(parts) == "]}"
    with pytest.raises(StopIteration):
        next(parts)


def test_frozen_mapping_compact_path_keeps_nested_iterator_lazy():
    consumed = []

    def rows():
        consumed.append(0)
        yield {"parameters": {"revision": 1}}

    payload = MappingProxyType({"parameters": MappingProxyType({"rows": rows()})})
    assert codec._TypedCanonicalEncoder()._bounded_container_part(payload) is None
    assert consumed == []
    with pytest.raises(CanonicalEncodingError, match="不支持类型: generator"):
        codec.typed_canonical_hash(payload)
    assert consumed == []
    expected = {"parameters": {"rows": [{"parameters": {"revision": 1}}]}}
    assert _streamed_bytes(payload) == codec.typed_canonical_bytes(expected)
    assert consumed == [0]
