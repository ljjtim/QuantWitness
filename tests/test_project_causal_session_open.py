"""已准入日期来源的开盘、生效边界与生产时间裁剪，不连接数据库。"""
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime

import pandas as pd
import pyarrow as pa
import pytest

from research_pipeline.catalog import CompiledCatalog
from research_pipeline.data_plane.temporal import VisibilityFilter
from research_pipeline.extensions.project_bundle import ProjectOperatorContext
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.project_causal_admission import (
    _validate_query_window, validate_project_causal_admitted_sources,
)
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.causal_time import CausalTimeContractError
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal import CausalReadTrace, daily_source_times
from research_pipeline.runtime.project_causal_worker import run_causal_entry
from research_pipeline.runtime.project_table_input import ProjectTableInput

from test_project_causal_admission import _recipe
from test_project_causal_daily import _daily, _daily_admitted, _iter


def _declaration(rule, decision="2024-01-08T09:30:00+08:00"):
    payload = _daily(decision=decision)
    payload["sources"][0]["daily_time"]["rule"] = rule
    payload["work_items"][0]["window_start"] = "2024-01-04T00:00:00+08:00"
    return payload


@pytest.mark.parametrize("rule,decision,expected", [
    ("session_open", "2024-01-08T09:29:59+08:00", [4., 5.]),
    ("session_open", "2024-01-08T09:30:00+08:00", [4., 5., 8.]),
    ("business_effective_date", "2024-01-07T23:59:59+08:00", [4., 5.]),
    ("business_effective_date", "2024-01-08T00:00:00+08:00", [4., 5., 8.]),
])
def test_date_rules_deliver_only_visible_rows(rule, decision, expected):
    plan = parse_causal_plan(_declaration(rule, decision))
    trace = CausalReadTrace(plan, plan.work_items[0])
    batches = list(trace.wrap_input("bars", _iter).iter_batches(batch_size=1))
    table = pa.Table.from_batches(batches)
    assert table["value"].to_pylist() == expected
    assert pa.types.is_date32(table.schema.field("date").type)
    facts = trace.core_time_facts().to_pandas()
    assert (facts.max_source_available_time <= pd.Timestamp(decision)).all()
    assert parse_causal_plan(plan.to_dict()) == plan
    observed, visible = daily_source_times(table["date"].to_pandas(), plan.sources[0].daily_time)
    assert observed.max() <= pd.Timestamp(decision)
    assert visible.max() <= pd.Timestamp(decision)


def test_business_state_can_take_effect_on_nontrading_date():
    binding = _declaration("business_effective_date")["sources"][0]["daily_time"]
    values = pd.Series([date(2024, 1, 7)], index=[17])
    observed, visible = daily_source_times(values, binding)
    assert observed.iloc[0] == visible.iloc[0] == pd.Timestamp("2024-01-07T00:00:00+08:00")
    assert observed.index.tolist() == visible.index.tolist() == [17]
    binding["rule"] = "session_open"
    with pytest.raises(CausalTimeContractError, match="冻结日历"):
        daily_source_times(values, binding)


@pytest.mark.parametrize("rule", ["session_open", "business_effective_date"])
def test_same_date_rule_does_not_require_successor_session(rule):
    payload = _declaration(rule)
    payload["sources"][0]["daily_time"]["sessions"] = ["2024-01-08"]
    plan = parse_causal_plan(payload)
    observations, available = daily_source_times(pd.Series([date(2024, 1, 8)]), plan.sources[0].daily_time)
    assert observations.iloc[0] == available.iloc[0]


@pytest.fixture(scope="module")
def catalog():
    return load_synthetic_compiled_catalog()


def _catalog_source(catalog, dataset_id, rule):
    base = _daily_admitted()
    dataset = catalog.datasets[dataset_id]
    fields = tuple(dataset["fields"])
    policy = catalog.policies[dataset["available_time_policy"]]
    event = dataset["event_time_field"]
    types = tuple((field, catalog.fields[field]["data_type"]) for field in fields)
    binding = next(item for item in catalog.bindings.values() if item["dataset_id"] == dataset_id)
    query = replace(base.query, dataset_id=dataset_id, dataset_version=dataset["dataset_version"], field_ids=fields)
    temporal = replace(base.temporal_selection, event_time_field=event, public_projection=fields,
                       required_scan_fields=fields, field_types=types,
                       source_timezone=policy["rules"].get("timezone"),
                       visibility_filter=VisibilityFilter(event, True) if rule == "session_open" else None)
    admitted = replace(base, query=query, catalog_hash=catalog.catalog_hash, event_time_field=event,
                       availability_policy_hash=typed_canonical_hash(dict(policy)), temporal_selection=temporal,
                       columns=tuple((field, binding["column_bindings"][field]["column"]) for field in fields),
                       field_types=types, primary_key=tuple(dataset["primary_key"]),
                       daily_availability_policy_ref=None, daily_availability_rule=None,
                       input_claim_ceiling=policy["rules"].get("claim_ceiling", "tradable_simulation"))
    payload = _declaration(rule)
    payload["sources"][0].update(columns=list(fields), observation_column=event, available_column=event)
    return payload, admitted


@pytest.mark.parametrize("dataset_id,rule", [
    ("cn_equity.session_open_state", "session_open"),
    ("cn_universe.st_status", "business_effective_date"),
])
def test_existing_catalog_date_sources_are_admitted(catalog, dataset_id, rule):
    payload, admitted = _catalog_source(catalog, dataset_id, rule)
    payload["sources"][0]["daily_time"]["sessions"].pop()
    validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=catalog)
    assert admitted.input_claim_ceiling == "research_observation"
    with pytest.raises(ResearchPackageError, match="冻结 Catalog"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted})
    with pytest.raises(ResearchPackageError, match="冻结 Catalog"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": replace(admitted, catalog_hash="f" * 64)}, catalog=catalog)


@pytest.mark.parametrize("mutation", ["rule", "policy_hash", "visibility", "claim", "calendar"])
def test_catalog_fact_cannot_be_replaced_by_date_declaration(catalog, mutation):
    payload, admitted = _catalog_source(catalog, "cn_equity.session_open_state", "session_open")
    if mutation == "rule":
        payload["sources"][0]["daily_time"]["rule"] = "business_effective_date"
    elif mutation == "policy_hash":
        admitted = replace(admitted, availability_policy_hash="f" * 64)
    elif mutation == "visibility":
        admitted = replace(admitted, temporal_selection=replace(admitted.temporal_selection,
                                                               visibility_filter=VisibilityFilter(admitted.event_time_field, False)))
    elif mutation == "claim":
        admitted = replace(admitted, input_claim_ceiling="tradable_simulation")
    else:
        payload["sources"][0]["daily_time"]["sessions"] = ["2024-01-08"]
    with pytest.raises(ResearchPackageError, match="Catalog|覆盖请求"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=catalog)


def test_listing_date_does_not_date_the_whole_instrument_record(catalog):
    payload, admitted = _catalog_source(catalog, "cn_instrument.master", "business_effective_date")
    with pytest.raises(ResearchPackageError, match="上市日期不能充当整条记录"):
        validate_project_causal_admitted_sources(_recipe(payload), {"prices": admitted}, catalog=catalog)


@pytest.mark.parametrize("clock", ["2024-02-01T00:00:00+00:00", "2024-02-01T08:00:00+08:00"])
def test_date_query_window_uses_source_timezone(clock):
    query = _daily_admitted().query
    _validate_query_window(query, datetime.fromisoformat("2024-01-04T00:00:00+08:00"),
                           datetime.fromisoformat("2024-01-09T23:59:59+08:00"),
                           fixed_clock=datetime.fromisoformat(clock), date_timezone="Asia/Shanghai")
    with pytest.raises(ResearchPackageError, match="窗口超出"):
        _validate_query_window(query, datetime.fromisoformat("2024-01-03T23:59:59+08:00"),
                               datetime.fromisoformat("2024-01-09T23:59:59+08:00"),
                               fixed_clock=datetime.fromisoformat(clock), date_timezone="Asia/Shanghai")


def test_state_lineage_cannot_change_date_rule():
    payload = _declaration("session_open")
    payload["state_scope"] = "carry"
    plan = parse_causal_plan(payload)
    trace = CausalReadTrace(plan, plan.work_items[0])
    list(trace.wrap_input("bars", _iter).iter_batches())
    payload["sources"][0]["daily_time"]["rule"] = "business_effective_date"
    changed = parse_causal_plan(payload)
    with pytest.raises(CausalTimeContractError, match="交易日历或时间规则"):
        CausalReadTrace(changed, changed.work_items[0], trace.lineage())


@pytest.mark.parametrize("rule", ["session_open", "business_effective_date"])
def test_worker_keeps_date_columns_and_filters_future_files(tmp_path, rule):
    path = tmp_path / "input.parquet"
    table = pa.table({"date": [date(2024, 1, day) for day in (4, 5, 8, 9)], "value": [4., 5., 8., 9.]})
    import pyarrow.parquet as pq
    pq.write_table(table, path, row_group_size=1)
    original = ProjectTableInput(port="bars", artifact_type="data.columnar.v1", source_identity="frozen",
                                 source_root=tmp_path, files=({"relative_path": path.name, "byte_size": path.stat().st_size},))
    payload = _declaration(rule)
    context = ProjectOperatorContext("fixture", "run", "node", "attempt",
                                     "2024-02-01T00:00:00+08:00", 0, {"causal_plan": payload})
    def entry(context, inputs, output_root):
        delivered = pa.Table.from_batches(list(inputs[0].iter_batches(batch_size=1)))
        assert delivered["value"].to_pylist() == [4., 5., 8.]
        assert pa.types.is_date32(delivered.schema.field("date").type)
        return delivered
    delivered, evidence = run_causal_entry(entry, context, (original,), tmp_path / "output",
        {"plan": payload, "inherited_lineage": [], "partition_identities": {"bars": {"2024-01": ["frozen"]}},
         "source_timezones": {"bars": "Asia/Shanghai"}})
    lineage = evidence["lineage"][0]
    assert lineage["delivered_dates"] == ["2024-01-04", "2024-01-05", "2024-01-08"]
    assert pd.Timestamp(lineage["available_time"]) <= pd.Timestamp(payload["work_items"][0]["decision_time"])


@pytest.mark.parametrize("rule", ["session_open", "business_effective_date"])
@pytest.mark.parametrize("value", [None, "2024-01-08T00:00:00+08:00", "2024-01-08T09:00:00"])
def test_date_only_sources_reject_missing_zoned_or_intraday_values(rule, value):
    binding = _declaration(rule)["sources"][0]["daily_time"]
    values = pd.Series([value])
    with pytest.raises(CausalTimeContractError, match="完整日期"):
        daily_source_times(values, binding)


@pytest.mark.parametrize("rule,visible", [
    ("session_open", "2024-01-09T09:30:00+08:00"),
    ("business_effective_date", "2024-01-09T00:00:00+08:00"),
])
def test_label_uses_strictly_future_date_observations(rule, visible):
    payload = _daily("label")
    payload["sources"][0]["daily_time"]["rule"] = rule
    plan = parse_causal_plan(payload)
    trace = CausalReadTrace(plan, plan.work_items[0])
    table = pa.Table.from_batches(list(trace.wrap_input("bars", _iter).iter_batches()))
    assert table["value"].to_pylist() == [9.]
    assert trace.core_time_facts().to_pandas().available_time.iloc[0] == pd.Timestamp(visible)
    _, available = daily_source_times(table["date"].to_pandas(), plan.sources[0].daily_time)
    assert available.iloc[0] == pd.Timestamp(visible)
    assert available.iloc[0] > plan.work_items[0].decision_time


def test_opening_state_does_not_advance_same_date_daily_close():
    payload = _declaration("session_open")
    history = deepcopy(payload["sources"][0])
    history["port"], history["request_id"] = "history", "history_prices"
    history["daily_time"]["rule"] = "next_session_open"
    payload["sources"].append(history)
    payload["work_items"][0]["source_partitions"]["history"] = ["2024-01"]
    plan = parse_causal_plan(payload)
    trace = CausalReadTrace(plan, plan.work_items[0])
    opening = pa.Table.from_batches(list(trace.wrap_input("bars", _iter).iter_batches()))
    history_rows = pa.Table.from_batches(list(trace.wrap_input("history", _iter).iter_batches()))
    assert opening["value"].to_pylist() == [4., 5., 8.]
    assert history_rows["value"].to_pylist() == [4., 5.]
    assert trace.core_time_facts().to_pandas().max_source_observation_time.iloc[0] == pd.Timestamp("2024-01-08T09:30:00+08:00")


def test_delivered_date_lineage_aggregates_actual_filtered_rows():
    payload = _declaration("session_open")
    payload["state_scope"] = "carry"
    plan = parse_causal_plan(payload)
    trace = CausalReadTrace(plan, plan.work_items[0])
    list(trace.wrap_input("bars", _iter).iter_batches(batch_size=1))
    original = trace.lineage()
    assert original[0]["delivered_dates"] == ["2024-01-04", "2024-01-05", "2024-01-08"]
    original[0]["delivered_dates"].append("2024-01-09")
    assert trace.lineage()[0]["delivered_dates"] == ["2024-01-04", "2024-01-05", "2024-01-08"]
    inherited = CausalReadTrace(plan, plan.work_items[0], trace.lineage())
    list(inherited.wrap_input("bars", _iter).iter_batches(batch_size=2))
    assert inherited.lineage()[0]["delivered_dates"] == trace.lineage()[0]["delivered_dates"]


@pytest.mark.parametrize("mutation", ["missing", "changed", "wrong_month"])
def test_inherited_date_lineage_requires_consistent_delivered_dates(mutation):
    payload = _declaration("session_open")
    payload["state_scope"] = "carry"
    plan = parse_causal_plan(payload)
    trace = CausalReadTrace(plan, plan.work_items[0])
    list(trace.wrap_input("bars", _iter).iter_batches())
    lineage = deepcopy(list(trace.lineage()))
    if mutation == "missing":
        lineage[0].pop("delivered_dates")
    elif mutation == "changed":
        lineage[0]["delivered_dates"].pop()
    else:
        lineage[0]["delivered_dates"].append("2024-02-01")
    with pytest.raises(CausalTimeContractError, match="交付日期|delivered_dates"):
        CausalReadTrace(plan, plan.work_items[0], lineage)


def test_daily_calendar_reuses_content_and_rebuilds_changed_sessions(monkeypatch):
    from research_pipeline.runtime import project_causal
    from research_pipeline.domain.time import TradingSessionCalendar
    project_causal._daily_calendar.cache_clear()
    original = TradingSessionCalendar.build
    calls = []
    def build(values):
        calls.append(tuple(values))
        return original(values)
    monkeypatch.setattr(TradingSessionCalendar, "build", build)
    binding = dict(sessions=["2024-01-04", "2024-01-05", "2024-01-08"],
                   rule="next_session_open", timezone="Asia/Shanghai")
    values = pd.Series([date(2024, 1, 4)])
    first = daily_source_times(values, binding)
    second = daily_source_times(values, deepcopy(binding))
    for left, right in zip(first, second):
        pd.testing.assert_series_equal(left, right)
    assert len(calls) == 1
    binding["sessions"].remove("2024-01-05")
    _, available = daily_source_times(values, binding)
    assert available.iloc[0] == pd.Timestamp("2024-01-08T09:30:00+08:00")
    assert len(calls) == 2
    for index in range(12):
        project_causal._daily_calendar((f"2024-02-{index + 1:02}",))
    assert project_causal._daily_calendar.cache_info().currsize == 8
    project_causal._daily_calendar.cache_clear()
