"""固定计划、受限读取和核心状态依赖的独立因果验收。"""

from copy import deepcopy

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform.causal_time import (
    CausalTimeContractError,
    attach_core_time_facts_arrow,
)
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal import CausalReadTrace


def _payload(kind="feature", state_scope="independent"):
    return {
        "kind": kind, "output_port": "out", "key_columns": ["asset"],
        "state_scope": state_scope,
        "sources": [{"port": "bars", "request_id": "request-1", "columns": ["value", "obs", "available"],
                     "observation_column": "obs", "available_column": "available"}],
        "work_items": [{"key_rows": [["A"], ["B"]], "decision_time": "2026-01-02T10:00:00+08:00",
                        "window_start": "2026-01-02T09:00:00+08:00" if kind == "feature" else "2026-01-02T10:00:00+08:00",
                        "window_end": "2026-01-02T10:00:00+08:00" if kind == "feature" else "2026-01-02T11:00:00+08:00",
                        "source_partitions": {"bars": ["2026-01"]}}],
    }


def _source_iter(*, columns, partition_ids, batch_size):
    frame = pd.DataFrame({
        "value": [1, 2, 3, 4],
        "obs": pd.to_datetime(["2026-01-02T09:30:00+08:00", "2026-01-02T10:00:00+08:00",
                               "2026-01-02T10:30:00+08:00", "2026-01-02T11:30:00+08:00"]),
        "available": pd.to_datetime(["2026-01-02T09:31:00+08:00", "2026-01-02T10:00:00+08:00",
                                     "2026-01-02T10:31:00+08:00", "2026-01-02T11:31:00+08:00"]),
    })
    assert partition_ids == ("2026-01",)
    yield from (("2026-01", batch) for batch in pa.Table.from_pandas(frame[list(columns)], preserve_index=False).to_batches(max_chunksize=batch_size))


def _trace(kind="feature", state_scope="independent"):
    plan = parse_causal_plan(_payload(kind, state_scope))
    return CausalReadTrace(plan, plan.work_items[0], source_partition_identities={"bars": {"2026-01": ["actual-content-id"]}})


@pytest.mark.parametrize("kind,expected", [("feature", [1, 2]), ("label", [3])])
def test_delivered_window_facts_roundtrip_and_attach(kind, expected, tmp_path):
    trace = _trace(kind)
    batches = list(trace.wrap_input("bars", _source_iter).iter_batches(columns=["value"], batch_size=2))
    assert pa.Table.from_batches(batches)["value"].to_pylist() == expected
    facts = trace.core_time_facts()
    assert facts["asset"].to_pylist() == ["A", "B"]
    target = tmp_path / "core-facts.parquet"
    pq.write_table(facts, target)
    result = attach_core_time_facts_arrow(
        pa.Table.from_pydict({"asset": ["B", "A"], "value": [10, 11]}),
        pq.read_table(target),
        key_columns=("asset",),
        is_feature=(kind == "feature"),
    ).to_pandas()
    assert len(result) == 2
    if kind == "feature":
        assert facts["source_partition_ids"][0].as_py() == ["actual-content-id"]
        assert facts["max_source_observation_time"][0].as_py() == pd.Timestamp("2026-01-02T10:00:00+08:00")
    else:
        assert facts["first_actual_observation_time"][0].as_py() == pd.Timestamp("2026-01-02T10:30:00+08:00")
        assert facts["last_actual_observation_time"][0].as_py() == pd.Timestamp("2026-01-02T10:30:00+08:00")
        assert facts["available_time"][0].as_py() == pd.Timestamp("2026-01-02T10:31:00+08:00")


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_explicit_future_or_horizon_read_is_rejected_before_delivery(kind):
    trace = _trace(kind)
    with pytest.raises(CausalTimeContractError, match="冻结窗口"):
        list(trace.wrap_input("bars", _source_iter).iter_batches(window_end="2026-01-02T11:30:00+08:00"))
    assert not trace.lineage()


def test_missing_delivered_trace_cannot_seal_output():
    trace = _trace()
    trace.wrap_input("bars", _source_iter).iter_batches()
    with pytest.raises(CausalTimeContractError, match="delivered-row"):
        trace.core_time_facts()


def test_only_yielded_batch_contributes_trace():
    trace = _trace()
    reader = trace.wrap_input("bars", _source_iter).iter_batches(batch_size=1)
    next(reader)
    reader.close()
    facts = trace.core_time_facts()
    assert facts["max_source_observation_time"][0].as_py() == pd.Timestamp("2026-01-02T09:30:00+08:00")


def test_inherited_label_lineage_is_rejected_before_next_window():
    trace = _trace("label", "carry")
    list(trace.wrap_input("bars", _source_iter).iter_batches())
    payload = _payload("label", "carry")
    payload["work_items"][0].update(decision_time="2026-01-02T10:45:00+08:00", window_start="2026-01-02T10:45:00+08:00")
    next_plan = parse_causal_plan(payload)
    with pytest.raises(CausalTimeContractError, match="超出当前窗口"):
        CausalReadTrace(next_plan, next_plan.work_items[0], trace.lineage(),
                        source_partition_identities={"bars": {"2026-01": ["actual-content-id"]}})


def test_inherited_lineage_is_conservatively_merged_and_content_bound():
    trace = _trace("feature", "carry")
    list(trace.wrap_input("bars", _source_iter).iter_batches())
    next_trace = CausalReadTrace(trace.plan, trace.item, trace.lineage(),
                                source_partition_identities={"bars": {"2026-01": ["actual-content-id"]}})
    assert next_trace.core_time_facts().equals(trace.core_time_facts())
    missing = trace.lineage()
    missing[0].pop("source_partition_ids")
    with pytest.raises(CausalTimeContractError, match="来源内容身份"):
        CausalReadTrace(trace.plan, trace.item, missing)
    with pytest.raises(CausalTimeContractError, match="内容身份"):
        CausalReadTrace(trace.plan, trace.item, trace.lineage(),
                        source_partition_identities={"bars": {"2026-01": ["different-content"]}})


def test_same_clock_many_single_key_items_merge_into_bounded_batches():
    payload = _payload()
    template = payload["work_items"][0]
    payload["work_items"] = [{**template, "key_rows": [[str(index)]]} for index in range(10_001)]
    plan = parse_causal_plan(payload)
    batches = list(plan.iter_work_items(max_keys=2048))
    assert len(batches) == 5
    assert sum(len(batch.key_rows) for batch in batches) == 10_001
    assert all(len(batch.key_rows) <= 2048 for batch in batches)
    assert parse_causal_plan(plan.to_dict()) == plan


@pytest.mark.parametrize("mutation", [
    lambda value: value["work_items"][0]["key_rows"].append(["A"]),
    lambda value: value["work_items"][0].update(window_end="2026-01-02T10:01:00+08:00"),
    lambda value: value["sources"][0].update(columns=["value"]),
])
def test_plan_rejects_ambiguous_keys_and_unbound_time(mutation):
    payload = deepcopy(_payload())
    mutation(payload)
    with pytest.raises(CausalTimeContractError):
        parse_causal_plan(payload)


def test_iterator_rejects_columns_partitions_and_batch_budget():
    for kwargs in ({"columns": ["secret"]}, {"partition_ids": ["2026-02"]}, {"batch_size": 65_537}):
        with pytest.raises(CausalTimeContractError):
            list(_trace().wrap_input("bars", _source_iter).iter_batches(**kwargs))


def test_restricted_input_port_is_read_only_and_does_not_expose_paths():
    source = _trace().wrap_input("bars", _source_iter)
    assert source.port == "bars"
    assert not hasattr(source, "source_root")
    assert not hasattr(source, "path")
    with pytest.raises(AttributeError):
        source.port = "other"


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_shared_clock_validated_once_and_matches_row_contract(kind, monkeypatch):
    from research_pipeline.runtime import project_causal
    from research_pipeline.platform.causal_time import (
        validate_feature_time_facts, validate_label_time_facts,
    )
    trace = _trace(kind)
    list(trace.wrap_input("bars", _source_iter).iter_batches())
    checks = []
    original = project_causal.validate_batch_time_facts

    def check(common, **kwargs):
        checks.append(common)
        original(common, **kwargs)

    monkeypatch.setattr(project_causal, "validate_batch_time_facts", check)
    table = trace.core_time_facts()
    assert len(table) == 2 and len(checks) == 1
    validate = validate_feature_time_facts if kind == "feature" else validate_label_time_facts
    validate(table.to_pandas())
    invalid = dict(checks[0])
    if kind == "feature":
        invalid["max_source_available_time"] = invalid["decision_time"] + pd.Timedelta(1, "ns")
    else:
        invalid["first_actual_observation_time"] = invalid["decision_time"]
    with pytest.raises(CausalTimeContractError):
        original(invalid, is_feature=kind == "feature")
    with pytest.raises(CausalTimeContractError):
        validate(pd.DataFrame([invalid]))
