"""流式 typed 编码的字节身份、逐行消费与标量快路径合同。"""
from __future__ import annotations

from decimal import Decimal
from types import MappingProxyType

import pytest

from research_pipeline.platform import canonical as codec
from research_pipeline.platform.errors import CanonicalEncodingError


def _streamed_bytes(value):
    return (
        '{"codec_version":' + codec.canonical_json(codec.TYPED_CANONICAL_V1_VERSION)
        + ',"value":' + "".join(codec._typed_canonical_parts(value)) + "}"
    ).encode("utf-8")


@pytest.mark.parametrize("value", [
    {},
    {"空": None, "真假": True, "假": False, "整数": -12, "浮点": -0.0, "文本": "中文\n\"\\"},
    {"large": 10 ** 100, "small": 5e-324, "negative": -1.25, "positive": 1e308},
    MappingProxyType({"z": 1, "a": "样本"}),
    [{"z": None, "a": False}, {"float": 0.1, "int": 1}, {}],
    {"metadata": {"version": 1}, "rows": [{"a": 1}, {"b": [True, None, "中文"]}]},
    ({"a": (1, 2)}, {"b": {"x": False}}),
])
def test_streamed_scalar_and_nested_values_preserve_exact_typed_bytes(value):
    assert _streamed_bytes(value) == codec.typed_canonical_bytes(value)
    assert codec.typed_canonical_hash_streamed(value) == codec.typed_canonical_hash(value)


def _nested_payload(streamed):
    def sequence(items):
        return iter(items) if streamed else items

    return {
        "rows": sequence([
            {"id": 1, "values": sequence([1, None, {"label": "中文", "enabled": True}])},
            {"id": 2, "values": sequence([]), "metadata": {"scale": -0.0}},
            {"id": 3, "values": ["尾行", False]},
        ]),
        "metadata": {"count": 3, "nested": {"flags": sequence([True, False])}},
    }


def test_nested_iterators_remain_recursive_and_preserve_typed_identity():
    expected = _nested_payload(False)
    assert _streamed_bytes(_nested_payload(True)) == codec.typed_canonical_bytes(expected)
    assert codec.typed_canonical_hash_streamed(_nested_payload(True)) == codec.typed_canonical_hash(expected)


def test_outer_iterator_delivers_only_the_current_scalar_row():
    consumed = []

    def rows():
        for index in range(3):
            consumed.append(index)
            yield {"id": index, "label": "样本", "value": None}

    parts = codec._typed_canonical_parts(rows())
    assert next(parts) == '{"type":"list","value":['
    assert consumed == []
    first_row = next(parts)
    assert consumed == [0]
    assert first_row == codec.canonical_json(codec._typed_canonical_value(
        {"id": 0, "label": "样本", "value": None},
    ))
    parts.close()
    assert consumed == [0]


def test_reused_mutable_row_and_separate_calls_are_not_cached():
    row = {"id": 0, "value": False}

    def rows():
        for index in range(3):
            row["id"] = index
            yield row

    expected = [{"id": index, "value": False} for index in range(3)]
    assert codec.typed_canonical_hash_streamed(rows()) == codec.typed_canonical_hash(expected)
    original = codec.typed_canonical_hash_streamed(row)
    row["value"] = True
    assert codec.typed_canonical_hash_streamed(row) == codec.typed_canonical_hash(row)
    assert codec.typed_canonical_hash_streamed(row) != original


def test_scalar_rows_use_one_json_dump_per_row(monkeypatch):
    rows = [{"id": index, "amount": -0.0, "text": "样本", "valid": True, "missing": None}
            for index in range(8)]
    expected = codec.typed_canonical_hash(rows)
    original_dumps = codec.json.dumps
    calls = []

    def observed_dumps(*args, **kwargs):
        calls.append(None)
        return original_dumps(*args, **kwargs)

    monkeypatch.setattr(codec.json, "dumps", observed_dumps)
    assert codec.typed_canonical_hash_streamed(iter(rows)) == expected
    assert len(calls) == len(rows) + 1


@pytest.mark.parametrize("value", [
    {1: "非法键"},
    {"a": float("nan")},
    {"a": float("inf")},
    {"a": -float("inf")},
    {"a": Decimal("0.1")},
    {"a": object()},
    {"a": [1, {"b": float("nan")}]},
])
def test_streamed_invalid_values_keep_exception_type_and_message(value):
    with pytest.raises(CanonicalEncodingError) as eager_error:
        codec.typed_canonical_bytes(value)
    with pytest.raises(type(eager_error.value)) as streamed_error:
        codec.typed_canonical_hash_streamed(value)
    assert str(streamed_error.value) == str(eager_error.value)


def test_nested_iterator_invalid_scalar_is_not_silently_accepted():
    with pytest.raises(CanonicalEncodingError, match="不接受 NaN 或 Inf"):
        codec.typed_canonical_hash_streamed({"rows": iter([{"value": float("nan")}])})


@pytest.mark.parametrize("sequence_type", [list, tuple])
def test_scalar_source_lists_keep_exact_bytes_and_detect_mutation(sequence_type):
    sources = sequence_type(["分区" + str(index) for index in range(59)])
    row = {"sources": sources, "day": "2024-01-02T16:00:00+00:00", "amount": -0.0, "empty": None}
    expected = codec.typed_canonical_bytes([row, row])
    assert _streamed_bytes(iter([row, row])) == expected
    assert codec.typed_canonical_hash_streamed(iter([row, row])) == codec.typed_canonical_hash([row, row])
    attacked = dict(row, sources=sequence_type([*sources[:-1], "篡改来源"]))
    assert codec.typed_canonical_hash_streamed(iter([attacked])) != codec.typed_canonical_hash([row])


def test_source_list_fast_path_reuses_encoding_within_one_call(monkeypatch):
    row = {"sources": ["分区" + str(index) for index in range(59)], "available": "2024-01-02", "value": None}
    expected = codec.typed_canonical_hash([row, row])
    original = codec._typed_canonical_value
    calls = []

    def observed(value):
        if isinstance(value, (list, tuple)):
            calls.append(None)
        return original(value)

    monkeypatch.setattr(codec, "_typed_canonical_value", observed)
    assert codec.typed_canonical_hash_streamed(iter([row, row])) == expected
    assert len(calls) == 1
