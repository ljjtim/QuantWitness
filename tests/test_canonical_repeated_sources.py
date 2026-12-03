"""重复来源列表的身份、异常和有界内存合同。"""
from __future__ import annotations

import hashlib
import tracemalloc
from decimal import Decimal

import pytest

from research_pipeline.platform import canonical as codec
from research_pipeline.platform.errors import CanonicalEncodingError


def _bytes(value):
    return (
        '{"codec_version":' + codec.canonical_json(codec.TYPED_CANONICAL_V1_VERSION)
        + ',"value":' + "".join(codec._typed_canonical_parts(value)) + "}"
    ).encode("utf-8")


def _sources():
    return [f"{index:064x}" for index in range(65)]


def _rows(count):
    sources = _sources()
    for index in range(count):
        yield {
            "code": f"{index % 200:06d}.XSHE",
            "decision_time": "2024-01-02T16:00:00+00:00",
            "available_time": "2024-01-02T16:00:00+00:00",
            "first_observation_time": "2024-01-02T09:30:00+00:00",
            "last_observation_time": "2024-01-02T15:00:00+00:00",
            "source_partition_ids": list(sources),
        }


def test_root_list_preserves_fixed_golden_bytes_and_hash():
    sources = ['分区"\\\n', "尾行"]
    value = [{"source_partition_ids": sources, "value": -0.0,
              "count": 1, "valid": True, "missing": None}, {}]
    expected = (
        '{"codec_version":"canonical-codec-v2-v1","value":{"type":"list","value":['
        '{"type":"object","value":{"count":{"type":"int","value":"1"},'
        '"missing":{"type":"null"},"source_partition_ids":{"type":"list","value":['
        '{"type":"str","value":"分区\\\"\\\\\\n"},{"type":"str","value":"尾行"}]},'
        '"valid":{"type":"bool","value":true},"value":{"type":"float","value":"-0x0.0p+0"}}},'
        '{"type":"object","value":{}}]}}'
    ).encode("utf-8")
    expected_hash = "0b09ba1af92391df88ea9c1956ebf058b98129ce17d5d4e42df0dd29a2cddd95"
    assert codec.typed_canonical_bytes(value) == expected
    assert _bytes(value) == expected
    assert _bytes(iter(value)) == expected
    assert codec.typed_canonical_hash(value) == expected_hash
    assert codec.typed_canonical_hash_streamed(value) == expected_hash
    assert codec.typed_canonical_hash_streamed(iter(value)) == expected_hash


@pytest.mark.parametrize("value", [
    list(range(257)),
    ["中文" * 1000] * 65,
    {f"column_{index:03d}": index for index in range(65)},
    {"a": ["中文", '"\\\n'], "b": (True, None, -0.0), "c": _sources(), "d": {}},
])
def test_batch_boundaries_and_mixed_values_preserve_bytes(value):
    expected = codec.typed_canonical_bytes(value)
    assert _bytes(value) == expected
    digest = hashlib.sha256(expected).hexdigest()
    assert codec.typed_canonical_hash(value) == digest
    assert codec.typed_canonical_hash_streamed(value) == digest


def test_actual_8192_row_shape_preserves_baseline_hash():
    expected = "b4fcc4fe198404603f2fb2e57886262cde5c5730dc07971a9b0ad6d41be5eabc"
    assert codec.typed_canonical_hash_streamed(_rows(8192)) == expected
    assert codec.typed_canonical_hash(list(_rows(8192))) == expected


@pytest.mark.parametrize("value", [
    {1: "非法键"},
    {"a": float("nan")},
    {"a": float("inf")},
    {"a": Decimal("0.1")},
    [{"a": _sources()}, {"a": object()}],
])
def test_ordinary_hash_keeps_eager_exception_order_and_message(value):
    with pytest.raises(Exception) as expected:
        codec.typed_canonical_bytes(value)
    with pytest.raises(type(expected.value)) as actual:
        codec.typed_canonical_hash(value)
    assert str(actual.value) == str(expected.value)


@pytest.mark.parametrize("nested", [False, True])
def test_ordinary_hash_rejects_iterator_without_consuming_it(nested):
    consumed = []

    def rows():
        consumed.append(True)
        yield {"source_partition_ids": _sources()}

    value = {"rows": rows()} if nested else rows()
    with pytest.raises(CanonicalEncodingError, match="不支持类型: generator"):
        codec.typed_canonical_hash(value)
    assert consumed == []


def test_reused_source_list_detects_mutation_and_invalid_values():
    sources = _sources()

    def rows():
        yield {"sources": sources}
        sources[0] = "来源已变化"
        yield {"sources": sources}
        sources[0] = "0000000000000000000000000000000000000000000000000000000000000000"
        yield {"sources": sources}

    expected = [{"sources": _sources()}, {"sources": ["来源已变化", *_sources()[1:]]},
                {"sources": _sources()}]
    assert _bytes(rows()) == codec.typed_canonical_bytes(expected)

    def invalid_rows():
        yield {"sources": sources}
        sources[0] = float("nan")
        yield {"sources": sources}

    with pytest.raises(CanonicalEncodingError, match="不接受 NaN 或 Inf"):
        codec.typed_canonical_hash_streamed(invalid_rows())


def test_cache_is_single_entry_and_call_local():
    encoder = codec._TypedCanonicalEncoder()
    for index in range(1024):
        source = [f"来源-{index}", *_sources()[1:]]
        assert "".join(encoder.parts(source)) == codec.canonical_json(codec._typed_canonical_value(source))
    assert encoder._source_snapshot == tuple(source)
    assert len(encoder._source_part) <= codec._SOURCE_CACHE_MAX_CHARACTERS
    fresh = codec._TypedCanonicalEncoder()
    assert fresh._source_snapshot is None
    assert fresh._source_part is None


@pytest.mark.parametrize("size", [256, 8192])
@pytest.mark.parametrize("streamed", [False, True])
def test_encoding_working_memory_does_not_expand_with_rows(size, streamed):
    # 普通入口的原始数据在测量前构造，测量编码新增内存。
    value = _rows(size) if streamed else list(_rows(size))
    tracemalloc.start()
    try:
        (codec.typed_canonical_hash_streamed if streamed else codec.typed_canonical_hash)(value)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 2 * 1024 * 1024


def test_large_scalar_collection_yields_before_building_typed_tree():
    parts = codec._typed_canonical_parts(["来源"] * 100000)
    assert next(parts) == '{"type":"list","value":['
    parts.close()
    parts = codec._typed_canonical_parts({str(index): ["来源"] * 65 for index in range(65)})
    assert next(parts) == '{"type":"object","value":{'
    parts.close()


def test_ordinary_hash_does_not_materialize_complete_typed_bytes(monkeypatch):
    value = list(_rows(16))
    expected = hashlib.sha256(codec.typed_canonical_bytes(value)).hexdigest()

    def forbidden(value):
        raise AssertionError("普通 hash 不应构建整份 typed 字节")

    monkeypatch.setattr(codec, "typed_canonical_bytes", forbidden)
    assert codec.typed_canonical_hash(value) == expected


def test_source_encoding_is_not_shared_between_hash_calls(monkeypatch):
    original = codec._typed_canonical_value
    calls = []
    sources = _sources()

    def observed(value):
        if value is sources:
            calls.append(None)
        return original(value)

    monkeypatch.setattr(codec, "_typed_canonical_value", observed)
    first = codec.typed_canonical_hash_streamed(iter([sources, sources]))
    second = codec.typed_canonical_hash_streamed(iter([sources, sources]))
    assert first == second
    assert len(calls) == 2


def test_key_row_tokens_preserve_types_zero_and_escaped_strings():
    row = [True, 1, False, 0, -0.0, 0.0, "1", '中文"\\\n\t', None]
    rows = [row, list(row), list(reversed(row))]
    expected = codec.typed_canonical_bytes(rows)
    assert _bytes(iter(rows)) == expected
    assert codec.typed_canonical_hash(rows) == hashlib.sha256(expected).hexdigest()
    assert codec.typed_canonical_hash_streamed(iter(rows)) == hashlib.sha256(expected).hexdigest()


def test_factor_then_entity_keys_reuse_scalar_tokens(monkeypatch):
    rows = [[f"{index % 200:06d}.XSHE", "2024-01-02", 1, f"factor_{index // 200:03d}"]
            for index in range(10000)]
    expected = hashlib.sha256(codec.typed_canonical_bytes(rows)).hexdigest()
    original = codec.json.dumps
    calls = []

    def observed(*args, **kwargs):
        calls.append(None)
        return original(*args, **kwargs)

    monkeypatch.setattr(codec.json, "dumps", observed)
    assert codec.typed_canonical_hash_streamed(iter(rows)) == expected
    # 200 个代码、50 个因子、1 个日期、1 个整数和外层版本各编码一次。
    assert len(calls) == 253


def test_scalar_token_cache_has_fixed_limits_and_is_call_local():
    encoder = codec._TypedCanonicalEncoder()
    for index in range(codec._SCALAR_TOKEN_CACHE_MAX_ITEMS + 20):
        value = [f"factor_{index}", index]
        assert "".join(encoder.parts(value)) == codec.canonical_json(codec._typed_canonical_value(value))
        assert len(encoder._scalar_tokens) <= codec._SCALAR_TOKEN_CACHE_MAX_ITEMS
    before = dict(encoder._scalar_tokens)
    value = ["长" * (codec._SCALAR_TOKEN_MAX_CHARACTERS + 1),
             1 << codec._SCALAR_TOKEN_MAX_INTEGER_BITS, True, -0.0, 0.0]
    assert "".join(encoder.parts(value)) == codec.canonical_json(codec._typed_canonical_value(value))
    assert encoder._scalar_tokens == before
    assert codec._TypedCanonicalEncoder()._scalar_tokens == {}


def test_key_row_iterator_is_not_consumed_ahead():
    consumed = []

    def rows():
        for index in range(3):
            consumed.append(index)
            yield ["000001.XSHE", "2024-01-02", 1, f"factor_{index}"]

    parts = codec._typed_canonical_parts(rows())
    assert next(parts) == '{"type":"list","value":['
    assert consumed == []
    assert next(parts) == codec.canonical_json(codec._typed_canonical_value(
        ["000001.XSHE", "2024-01-02", 1, "factor_0"],
    ))
    assert consumed == [0]
    parts.close()
    assert consumed == [0]
