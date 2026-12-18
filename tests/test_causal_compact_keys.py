"""紧凑因果键保持原顺序、批次、全局唯一性与有界展开。"""
from copy import deepcopy
from itertools import permutations, product
import tracemalloc

import pytest

from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.causal_time import CausalTimeContractError
from research_pipeline.platform.project_causal_contract import CausalKeyProduct, parse_causal_plan
from research_pipeline.packages.project_causal_admission import project_causal_request_ids


def compact_plan(axes=None, order=None, *, kind="feature"):
    axes = [["A", "B"], ["2026-01-02"], [1], ["alpha1", "alpha2"]] if axes is None else axes
    return {
        "kind": kind, "output_port": "features" if kind == "feature" else "labels", "state_scope": "independent",
        "key_columns": ["entity_id", "observation_session", "window_sessions", "feature_id"] if kind == "feature" else ["entity_id", "observation_session", "horizon_sessions"],
        "sources": [{"port": "bars", "request_id": "daily", "columns": ["entity_id", "obs", "available", "value"],
                     "observation_column": "obs", "available_column": "available"}],
        "work_items": [{"key_axes": axes, "key_order": ([3, 0, 1, 2] if kind == "feature" else [0, 1, 2]) if order is None else order,
            "decision_time": "2026-01-02T10:00:00+08:00", "window_start": "2026-01-02T09:00:00+08:00" if kind == "feature" else "2026-01-02T10:00:00+08:00",
            "window_end": "2026-01-02T10:00:00+08:00" if kind == "feature" else "2026-01-02T11:00:00+08:00",
            "source_partitions": {"bars": ["2026-01"]}}],
    }


def explicit_plan(raw):
    result = deepcopy(raw)
    for item in result["work_items"]:
        if "key_rows" in item:
            continue
        axes, order = item.pop("key_axes"), item.pop("key_order")
        rows = []
        for values in product(*(axes[column] for column in order)):
            row = [None] * len(axes)
            for column, value in zip(order, values):
                row[column] = value
            rows.append(row)
        item["key_rows"] = rows
    return result


@pytest.mark.parametrize("order", list(permutations(range(4))))
def test_compact_keys_all_loop_orders_and_sequence_slices(order):
    raw = compact_plan([["A", "B"], ["2026-01-02", "2026-01-03"], [1, 2], ["x", "y", "z"]], list(order))
    actual = parse_causal_plan(raw).work_items[0].key_rows
    expected = parse_causal_plan(explicit_plan(raw)).work_items[0].key_rows
    assert len(actual) == len(expected)
    assert tuple(actual) == expected == tuple(actual)
    for key in expected:
        assert key in actual
    assert ("unknown", *expected[0][1:]) not in actual
    for position in (0, 1, 17, -1, -len(actual)):
        assert actual[position] == expected[position]
    for selection in (slice(None, 4), slice(3, 11, 2), slice(-6, None), slice(None, None, -1), slice(9, 3), slice(100, 110)):
        assert actual[selection] == expected[selection]
    with pytest.raises(IndexError):
        actual[len(actual)]


@pytest.mark.parametrize("max_keys", [1, 7, 8192, 10000])
def test_compact_batches_equal_plain_with_cross_item_merge_and_window_change(max_keys):
    raw = compact_plan([[str(i) for i in range(211)], ["2026-01-02"], [1], ["a" + str(i) for i in range(81)]])
    second = deepcopy(raw["work_items"][0])
    second["key_axes"][3] = ["b" + str(i) for i in range(43)]
    third = deepcopy(second)
    third["key_axes"][1] = ["2026-01-03"]
    third["decision_time"] = third["window_end"] = "2026-01-03T10:00:00+08:00"
    raw["work_items"] = [third, raw["work_items"][0], second]
    compact = parse_causal_plan(raw)
    plain = parse_causal_plan(explicit_plan(raw))
    assert list(compact.iter_work_items(max_keys)) == list(plain.iter_work_items(max_keys))
    assert all(type(item.key_rows) is tuple and len(item.key_rows) <= max_keys for item in compact.iter_work_items(max_keys))
    assert compact.to_dict()["work_items"][0]["key_axes"][3][0] == "a0"
    assert compact.to_dict()["work_items"][1]["key_axes"][3][0] == "b0"


def test_compact_label_keys_and_identity_are_explicit():
    raw = compact_plan([["A", "B"], ["2026-01-02"], [1, 5]], kind="label")
    compact = parse_causal_plan(raw)
    plain = parse_causal_plan(explicit_plan(raw))
    assert list(compact.iter_work_items()) == list(plain.iter_work_items())
    assert parse_causal_plan(compact.to_dict()).to_dict() == compact.to_dict()
    assert typed_canonical_hash(compact.to_dict()) != typed_canonical_hash(plain.to_dict())
    assert "key_rows" not in compact.to_dict()["work_items"][0]
    assert "key_axes" not in plain.to_dict()["work_items"][0]


@pytest.mark.parametrize("mutation", ["empty_axes", "empty_axis", "width", "duplicate", "numeric_duplicate", "null", "mapping", "nan", "infinity", "order_missing", "order_duplicate", "order_bool", "order_wide", "order_negative", "both", "missing_order", "feature_future", "label_past", "label_empty", "naive", "missing_port"])
def test_compact_keys_reject_invalid_axes_order_and_time(mutation):
    raw = compact_plan()
    item = raw["work_items"][0]
    if mutation == "empty_axes": item["key_axes"] = []
    elif mutation == "empty_axis": item["key_axes"][0] = []
    elif mutation == "width": item["key_axes"].pop(); item["key_order"] = [0, 1, 2]
    elif mutation == "duplicate": item["key_axes"][0] = ["A", "A"]
    elif mutation == "numeric_duplicate": item["key_axes"][0] = [1, True]
    elif mutation == "null": item["key_axes"][0] = [None]
    elif mutation == "mapping": item["key_axes"][0] = [{}]
    elif mutation == "nan": item["key_axes"][0] = [float("nan")]
    elif mutation == "infinity": item["key_axes"][0] = [float("inf")]
    elif mutation == "order_missing": item["key_order"] = [0, 1, 2]
    elif mutation == "order_duplicate": item["key_order"] = [0, 1, 2, 2]
    elif mutation == "order_bool": item["key_order"] = [False, 1, 2, 3]
    elif mutation == "order_wide": item["key_order"] = [0, 1, 2, 4]
    elif mutation == "order_negative": item["key_order"] = [0, 1, 2, -1]
    elif mutation == "both": item["key_rows"] = [["A", "2026-01-02", 1, "alpha1"]]
    elif mutation == "missing_order": item.pop("key_order")
    elif mutation == "feature_future": item["window_end"] = "2026-01-02T11:00:00+08:00"
    elif mutation.startswith("label"):
        raw["kind"] = "label"
        item["window_end"] = "2026-01-02T11:00:00+08:00" if mutation == "label_past" else item["decision_time"]
        if mutation == "label_empty": item["window_start"] = item["decision_time"]
    elif mutation == "naive": item["decision_time"] = "2026-01-02T10:00:00"
    else: item["source_partitions"] = {}
    with pytest.raises(CausalTimeContractError):
        parse_causal_plan(raw)


@pytest.mark.parametrize("representations", [("compact", "compact"), ("plain", "compact"), ("compact", "plain"), ("plain", "plain")])
@pytest.mark.parametrize("overlap", [True, False])
def test_global_unique_keys_without_product_expansion(representations, overlap, monkeypatch):
    raw = compact_plan()
    other = deepcopy(raw["work_items"][0])
    other["key_axes"][0] = ["B", "C"] if overlap else ["C", "D"]
    raw["work_items"].append(other)
    explicit = explicit_plan(raw)
    for index, mode in enumerate(representations):
        if mode == "plain": raw["work_items"][index] = explicit["work_items"][index]
    monkeypatch.setattr(CausalKeyProduct, "__iter__", lambda self: pytest.fail("查重不能展开笛卡尔积"))
    if overlap:
        with pytest.raises(CausalTimeContractError, match="全局唯一"):
            parse_causal_plan(raw)
    else:
        plan = parse_causal_plan(raw)
        assert sum(len(item.key_rows) for item in plan.work_items) == 8


def test_large_compact_product_parse_serialize_and_first_batch_are_bounded(monkeypatch):
    # 13,590,400键仅用722个轴值表示，读取第一批不得生成其余键。
    raw = compact_plan([[str(i) for i in range(200)], [str(i) for i in range(248)], [1], [str(i) for i in range(274)]])
    parse_causal_plan(compact_plan())
    monkeypatch.setattr(CausalKeyProduct, "__iter__", lambda self: pytest.fail("准入或序列化不能展开键"))
    calls = []
    getitem = CausalKeyProduct.__getitem__
    def bounded(self, index):
        if isinstance(index, slice):
            calls.append(index)
            assert len(range(*index.indices(len(self)))) <= 8192
        return getitem(self, index)
    monkeypatch.setattr(CausalKeyProduct, "__getitem__", bounded)
    tracemalloc.start()
    try:
        plan = parse_causal_plan(raw)
        assert len(plan.work_items[0].key_rows) == 13590400
        payload = plan.to_dict()
        assert project_causal_request_ids({"causal_plan": payload}) == {"daily"}
        batch = next(plan.iter_work_items())
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert len(batch.key_rows) == 8192
    assert len(calls) == 1
    assert peak < 8 * 1024 * 1024
    assert len(str(payload)) < 10000


@pytest.mark.parametrize("budget", [0, -1, 1.5, True])
def test_compact_batches_reject_invalid_budget(budget):
    with pytest.raises(CausalTimeContractError):
        next(parse_causal_plan(compact_plan()).iter_work_items(budget))


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_compact_keys_pass_real_recipe_and_catalog_binding_without_expansion(kind, monkeypatch):
    from test_project_causal_admission import _declaration, _recipe, _query, _validate, _admitted
    from research_pipeline.data_plane.query_ir import QueryPurpose
    from research_pipeline.packages.project_causal_admission import validate_project_causal_admitted_sources
    raw = _declaration(kind)
    item = raw["work_items"][0]
    rows = item.pop("key_rows")
    item["key_axes"] = [[value] for value in rows[0]]
    item["key_order"] = list(range(len(rows[0])))
    monkeypatch.setattr(CausalKeyProduct, "__iter__", lambda self: pytest.fail("准入不得展开键"))
    recipe = _recipe(raw)
    query = _query(QueryPurpose.FEATURE if kind == "feature" else QueryPurpose.LABEL)
    _validate(recipe, query, kind=kind)
    validate_project_causal_admitted_sources(recipe, {"prices": _admitted(query)})


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_compact_key_batches_keep_core_causal_time_facts(kind):
    from test_project_causal_core import _payload, _source_iter
    from research_pipeline.runtime.project_causal import CausalReadTrace
    import pandas as pd
    raw = _payload(kind)
    compact = deepcopy(raw)
    item = compact["work_items"][0]
    item["key_axes"] = [[row[0] for row in item.pop("key_rows")]]
    item["key_order"] = [0]
    facts = []
    for payload in (raw, compact):
        plan = parse_causal_plan(payload)
        results = []
        for batch in plan.iter_work_items(1):
            trace = CausalReadTrace(plan, batch, source_partition_identities={"bars": {"2026-01": ["actual-content-id"]}})
            list(trace.wrap_input("bars", _source_iter).iter_batches(columns=["value"], batch_size=2))
            results.append(trace.core_time_facts().to_pandas())
        facts.append(pd.concat(results, ignore_index=True))
    pd.testing.assert_frame_equal(facts[0], facts[1])
