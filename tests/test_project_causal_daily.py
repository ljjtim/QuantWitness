"""日频日期绑定、可见边界及模型交接验收，不连接数据库。"""

from contextlib import nullcontext
from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane.query_ir import DateRangeV1, QueryPurpose
from research_pipeline.data_plane.temporal import (
    EffectiveIntervalSelector, RevisionSelector, SelectionClock, VisibilityFilter,
)
from research_pipeline.extensions.project_bundle import ExtensionError, _freeze_payload
from research_pipeline.research.dataframe_budget import PandasFrameBudget
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.project_causal_admission import validate_project_causal_admitted_sources
from research_pipeline.platform.causal_time import CausalTimeContractError
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal import CausalReadTrace
from research_pipeline.runtime.project_causal_execution import _write_daily_causal_artifact
from research_pipeline.runtime.walk_forward_model_execution import _load_table, _validate_label_row_group_boundaries

from test_project_causal_admission import _admitted, _query, _recipe
from test_project_causal_core import _payload


def _daily(kind="feature", decision="2024-01-08T09:30:00+08:00"):
    payload = _payload(kind)
    payload["sources"] = [{
        "port": "bars", "request_id": "prices", "columns": ["date", "value"],
        "observation_column": "date", "available_column": "date",
        "daily_time": {"rule": "next_session_open", "timezone": "Asia/Shanghai",
                       "calendar_id": "cn-fixture", "calendar_source": "固定测试交易日历",
                       "sessions": ["2024-01-04", "2024-01-05", "2024-01-08", "2024-01-09", "2024-01-10"]},
    }]
    payload["work_items"][0].update(
        decision_time=decision,
        window_start="2024-01-04T15:00:00+08:00" if kind == "feature" else decision,
        window_end=decision if kind == "feature" else "2024-01-09T15:00:00+08:00",
        source_partitions={"bars": ["2024-01"]},
    )
    return payload


def _iter(*, columns, partition_ids, batch_size):
    table = pa.table({"date": [date(2024, 1, day) for day in (4, 5, 8, 9)], "value": [4., 5., 8., 9.]})
    for batch in table.select(columns).to_batches(max_chunksize=batch_size):
        yield "2024-01", batch


@pytest.mark.parametrize("decision,expected", [
    ("2024-01-08T09:29:59+08:00", [4.]),
    ("2024-01-08T09:30:00+08:00", [4., 5.]),
])
def test_next_actual_session_open_controls_delivery(decision, expected):
    plan = parse_causal_plan(_daily(decision=decision))
    trace = CausalReadTrace(plan, plan.work_items[0])
    output = pa.Table.from_batches(list(trace.wrap_input("bars", _iter).iter_batches()))
    assert output["value"].to_pylist() == expected
    assert pa.types.is_date32(output.schema.field("date").type)
    facts = trace.core_time_facts().to_pandas()
    assert (facts.max_source_available_time <= pd.Timestamp(decision)).all()
    assert parse_causal_plan(plan.to_dict()) == plan


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_daily_schedule_keeps_original_keys_windows_and_visibility(kind):
    from research_pipeline.platform.daily_schedule import freeze_schedule

    original = _daily(kind)
    rule = {"first_observation": "2024-01-05", "last_observation": "2024-01-05",
            "instruments": ["A"], "start_offset": -1 if kind == "feature" else 1,
            "end_offset": 1 if kind == "feature" else 2,
            "start_time": "15:00:00" if kind == "feature" else "09:30:00",
            "end_time": "09:30:00" if kind == "feature" else "15:00:00",
            "constant_axes": {"window_sessions": [2], "feature_id": ["value"]} if kind == "feature"
                             else {"horizon_sessions": [1]}}
    original["key_columns"] = ["entity_id", "observation_session", *rule["constant_axes"]]
    rule["key_order"] = list(range(len(original["key_columns"])))
    item = original["work_items"][0]
    for key in ("key_axes", "key_order"):
        item.pop(key, None)
    item["key_rows"] = [["A", "2024-01-08", *(v[0] for v in rule["constant_axes"].values())]]
    explicit = parse_causal_plan(original)
    compact = {k: v for k, v in original.items() if k != "work_items"}
    compact["daily_schedule"] = rule
    plan = parse_causal_plan(freeze_schedule(compact, {}))
    assert list(plan.iter_work_items()) == list(explicit.iter_work_items())
    for current in (explicit, plan):
        trace = CausalReadTrace(current, next(current.iter_work_items()))
        values = pa.Table.from_batches(list(trace.wrap_input("bars", _iter).iter_batches()))
        assert values["value"].to_pylist() == ([4., 5.] if kind == "feature" else [8., 9.])
        if kind == "label":
            assert trace.core_time_facts().to_pandas().available_time.iloc[0] == pd.Timestamp("2024-01-10T09:30:00+08:00")


def test_label_matures_at_next_session_after_last_observation():
    plan = parse_causal_plan(_daily("label"))
    trace = CausalReadTrace(plan, plan.work_items[0])
    assert pa.Table.from_batches(list(trace.wrap_input("bars", _iter).iter_batches()))["value"].to_pylist() == [8., 9.]
    assert trace.core_time_facts().to_pandas().available_time.iloc[0] == pd.Timestamp("2024-01-10T09:30:00+08:00")


@pytest.mark.parametrize("timezone,warmup,reason", [("UTC", 0, "Asia/Shanghai"), ("Asia/Shanghai", 1, "静态证券")])
def test_daily_schedule_rejects_unsupported_clock_and_static_warmup(timezone, warmup, reason):
    from research_pipeline.platform.daily_schedule import freeze_schedule

    plan = _daily()
    del plan["work_items"]
    plan["sources"][0]["daily_time"]["timezone"] = timezone
    plan["key_columns"] = ["entity_id", "observation_session", "window_sessions", "feature_id"]
    plan["daily_schedule"] = {
        "first_observation": "2024-01-05", "last_observation": "2024-01-05", "instruments": ["A"],
        "warmup_sessions": warmup, "start_offset": 0, "end_offset": 0,
        "start_time": "15:00:00", "end_time": "15:00:00",
        "constant_axes": {"window_sessions": [1], "feature_id": ["value"]}, "key_order": [0, 1, 2, 3],
    }
    with pytest.raises(CausalTimeContractError, match=reason):
        freeze_schedule(plan, {})


def test_daily_schedule_separates_history_eligibility_and_mature_labels():
    from research_pipeline.platform.daily_schedule import freeze_schedule

    days = ["2024-01-30", "2024-01-31", "2024-02-01", "2024-02-02", "2024-02-05"]
    sources = {"members": {days[0]: {"A"}, days[1]: {"B", "C"}},
               "prices": {days[0]: {"A", "B"}, days[1]: {"B", "C"}}}
    for kind in ("feature", "label"):
        plan = _daily(kind)
        del plan["work_items"]
        plan["sources"][0]["daily_time"]["sessions"] = days
        axes = {"window_sessions": [2], "feature_id": ["value"]} if kind == "feature" else {"horizon_sessions": [1]}
        plan["key_columns"] = ["entity_id", "observation_session", *axes]
        rule = {"first_observation": days[0], "last_observation": days[1] if kind == "feature" else days[0],
                "constant_axes": axes, "key_order": list(range(len(plan["key_columns"]))),
                "membership_request_id": "members", "start_offset": 0 if kind == "feature" else 1,
                "end_offset": 1 if kind == "feature" else 2, "start_time": "09:30:00", "end_time": "09:30:00"}
        if kind == "feature":
            rule.update(presence_request_id="prices", warmup_sessions=1)
        plan["daily_schedule"] = rule
        frozen = parse_causal_plan(freeze_schedule(plan, sources))
        actual = [list(item.key_rows) for item in frozen.work_items]
        if kind == "feature":
            assert [[key[0] for key in group] for group in actual] == [["A", "B"], ["B", "C"]]
            assert frozen.work_items[1].source_partitions["bars"] == ("2024-01", "2024-02")
        else:
            assert actual == [[("A", days[1], 1)]]
            rule["warmup_sessions"] = 1
            with pytest.raises(CausalTimeContractError, match="仅特征"):
                freeze_schedule(plan, sources)


def test_direct_schedule_requires_original_source(tmp_path, monkeypatch):
    from research_pipeline.application.daily_schedule import bind_daily_schedules, verify_schedule_sources
    from research_pipeline.data_plane import direct_sources

    path = tmp_path / "source"
    path.write_bytes(b"one")
    plan = _daily()
    del plan["work_items"]
    plan["key_columns"] = ["entity_id", "observation_session", "window_sessions", "feature_id"]
    plan["daily_schedule"] = {
        "first_observation": "2024-01-04", "last_observation": "2024-01-05",
        "membership_request_id": "prices", "start_offset": 0, "end_offset": 0,
        "start_time": "15:00:00", "end_time": "15:00:00",
        "constant_axes": {"window_sessions": [1], "feature_id": ["value"]},
        "key_order": [0, 1, 2, 3],
    }
    args = SimpleNamespace(data_db=path, source_db=())
    source = replace(_daily_admitted(), source_profile="source", instrument_field="value")
    keys = pa.table({"date": [date(2024, 1, 4), date(2024, 1, 5)], "value": ["A", "B"]})
    monkeypatch.setattr(direct_sources, "no_spill_budget", lambda b, e: (b, e))
    monkeypatch.setattr(direct_sources, "open_projected_stream",
                        lambda *a, **kw: nullcontext(keys.select(kw["columns"]).to_batches()))

    def bind(admitted):
        return bind_daily_schedules(
            _recipe(plan), {"prices": admitted}, {"prices": SimpleNamespace(memory_bytes=65536)},
            {"prices": None}, archive=None, args=args,
        )

    original = bind(source)["project"].parameters["causal_plan"]
    bars = plan["sources"][0]
    plan["sources"].insert(0, {**bars, "request_id": "status", "port": "st",
                               "daily_time": {**bars["daily_time"], "rule": "business_effective_date"}})
    plan["daily_schedule"]["source_windows"] = {"st": {
        "start_offset": 0, "end_offset": 0, "start_time": "00:00:00", "end_time": "00:00:00"}}
    node = bind(source)["project"]
    plan["sources"].reverse()
    reversed_plan = bind(source)["project"].parameters["causal_plan"]
    assert node.parameters["causal_plan"]["work_items"] == reversed_plan["work_items"]
    assert original["entity_pools"] == reversed_plan["entity_pools"]
    recipe = SimpleNamespace(nodes=(node,))
    frozen = _freeze_payload(node.parameters)["causal_plan"]
    assert [item.key_rows[0][0] for item in parse_causal_plan(frozen).work_items] == ["A", "B"]
    verify_schedule_sources(recipe, args)
    with pytest.raises(ValueError, match="排程键"):
        bind(_published())
    path.write_bytes(b"changed")
    with pytest.raises(ValueError, match="重新准入"):
        verify_schedule_sources(recipe, args)


@pytest.mark.parametrize("field", ["database", "path", "Database", "PATH"])
def test_project_parameters_cannot_supply_storage_fields(field):
    with pytest.raises(ExtensionError, match=field):
        _freeze_payload({"design": [{"source_files": {"source": {field: "arbitrary"}}}]})


@pytest.mark.parametrize("sessions", [
    ["2024-01-04", "2024-01-05", "2024-01-08", "2024-01-09"],
    ["2024-01-04", "2024-01-08", "2024-01-09", "2024-01-10"],
])
def test_missing_calendar_observation_or_successor_is_rejected(sessions):
    payload = _daily()
    payload["sources"][0]["daily_time"]["sessions"] = sessions
    plan = parse_causal_plan(payload)
    with pytest.raises(CausalTimeContractError, match="冻结日历|后续交易日"):
        list(CausalReadTrace(plan, plan.work_items[0]).wrap_input("bars", _iter).iter_batches())


@pytest.mark.parametrize("mutation", [
    {"rule": "same_day_close"}, {"timezone": "UTC"}, {"open_time": "08:00"},
    {"sessions": ["2024-01-05", "2024-01-04"]}, {"calendar_source": ""},
])
def test_binding_cannot_advance_visibility_or_hide_calendar_source(mutation):
    payload = _daily()
    payload["sources"][0]["daily_time"].update(mutation)
    with pytest.raises(CausalTimeContractError):
        parse_causal_plan(payload)


def test_calendar_changes_cannot_inherit_old_lineage():
    payload = _daily()
    payload["state_scope"] = "carry"
    plan = parse_causal_plan(payload)
    trace = CausalReadTrace(plan, plan.work_items[0])
    list(trace.wrap_input("bars", _iter).iter_batches())
    payload["sources"][0]["daily_time"]["calendar_source"] = "另一来源"
    changed = parse_causal_plan(payload)
    with pytest.raises(CausalTimeContractError, match="交易日历或时间规则"):
        CausalReadTrace(changed, changed.work_items[0], trace.lineage())


def _daily_admitted():
    query = replace(_query(), field_ids=("date", "value"), time_range=DateRangeV1(date(2024, 1, 4), date(2024, 1, 9)))
    types = (("date", "date32"), ("value", "float64"))
    base = _admitted()
    temporal = replace(base.temporal_selection, event_time_field="date", public_projection=query.field_ids,
                       required_scan_fields=query.field_ids, field_types=types, visibility_filter=None)
    return replace(base, query=query, event_time_field="date", columns=(("date", "date"), ("value", "value")),
                   field_types=types, temporal_selection=temporal,
                   daily_availability_policy_ref="available.daily.v1", daily_availability_rule="next_session_open")


def _published():
    base = _daily_admitted()
    query = replace(base.query, dataset_id="factor.fixture.daily", as_of="2024-01-10")
    temporal = replace(base.temporal_selection, selection_clock=SelectionClock("consumer_decision_time"),
                       source_timezone=None, visibility_filter=VisibilityFilter("date", False))
    return replace(base, query=query, temporal_selection=temporal, source_profile="factor",
                   factor_publication=SimpleNamespace(storage_map={"prices": object()}))


@pytest.mark.parametrize("clock,expected", [("09:29:59", [4.]), ("09:30:00", [4., 5.])])
def test_published_feature_rejects_future_observations(clock, expected):
    declaration = _daily(decision=f"2024-01-08T{clock}+08:00")
    validate_project_causal_admitted_sources(_recipe(declaration), {"prices": _published()})
    plan = parse_causal_plan(declaration)
    for future in (8., 1e12):
        def batches(*, columns, partition_ids, batch_size):
            table = pa.table({"date": [date(2024, 1, d) for d in (4, 5, 8, 9)],
                              "value": [4., 5., future, -future]})
            yield "2024-01", table.select(columns).to_batches()[0]

        trace = CausalReadTrace(plan, plan.work_items[0])
        result = pa.Table.from_batches(list(trace.wrap_input("bars", batches).iter_batches()))
        assert result["value"].to_pylist() == expected
        assert all(day < date(2024, 1, 8) for day in result["date"].to_pylist())


def test_published_feature_requires_exclusive_visibility_and_original_policy():
    source = _published()
    decision = "2024-01-10T09:30:00+08:00"
    for mutation in (
        replace(source, daily_availability_policy_ref=None, daily_availability_rule=None),
        replace(source, query=replace(source.query, purpose=QueryPurpose.AUDIT)),
        replace(source, query=replace(source.query, limit=1)),
        replace(source, query=replace(source.query, as_of="2024-01-09")),
        replace(source, query=replace(source.query, as_of=None)),
        source.bind_consumer_time(date(2024, 1, 9)),
        *(replace(source, temporal_selection=replace(source.temporal_selection, **overrides)) for overrides in (
            {"visibility_filter": None}, {"visibility_filter": VisibilityFilter("date", True)},
            {"selection_clock": SelectionClock("consumer_observation_time")},
            {"revision_selector": RevisionSelector(("date",), ("value",))},
            {"effective_interval_selector": EffectiveIntervalSelector(("value",), "date", "value", True, False)},
        )),
    ):
        with pytest.raises(ResearchPackageError):
            validate_project_causal_admitted_sources(_recipe(_daily(decision=decision)), {"prices": mutation})
    with pytest.raises(ResearchPackageError, match="Feature"):
        validate_project_causal_admitted_sources(_recipe(_daily("label")), {"prices": source})
    declaration = _daily()
    declaration["sources"][0]["daily_time"]["rule"] = "business_effective_date"
    with pytest.raises(ResearchPackageError):
        validate_project_causal_admitted_sources(_recipe(declaration), {"prices": source})


def test_daily_admission_requires_catalog_rule_and_calendar_closure():
    declaration = _daily()
    admitted = _daily_admitted()
    validate_project_causal_admitted_sources(_recipe(declaration), {"prices": admitted})
    validate_project_causal_admitted_sources(_recipe(declaration), {"prices": replace(
        admitted, temporal_selection=replace(admitted.temporal_selection, source_timezone=None))})
    with pytest.raises(ResearchPackageError, match="Catalog"):
        validate_project_causal_admitted_sources(_recipe(declaration), {"prices": replace(
            admitted, temporal_selection=replace(admitted.temporal_selection, source_timezone="UTC"))})
    with pytest.raises(ResearchPackageError, match="Catalog"):
        validate_project_causal_admitted_sources(_recipe(declaration), {"prices": replace(
            admitted, daily_availability_policy_ref=None, daily_availability_rule=None)})
    declaration["sources"][0]["daily_time"]["sessions"] = ["2024-01-04", "2024-01-05"]
    with pytest.raises(ResearchPackageError, match="覆盖请求"):
        validate_project_causal_admitted_sources(_recipe(declaration), {"prices": admitted})


def test_daily_causal_metadata_and_label_physical_boundaries(tmp_path):
    plan = parse_causal_plan(_daily("label"))
    commits = []
    root = tmp_path / "objects"
    for index, day in enumerate((8, 9)):
        target = root / str(index) / "labels"
        target.mkdir(parents=True)
        pd.DataFrame({"label_end_time": [pd.Timestamp(f"2024-01-{day:02d}T15:00:00+08:00").tz_convert("UTC")],
                      "horizon_sessions": [1], "label_value": [0.01 * index]}).to_parquet(target / "data.parquet", index=False)
        commits.append(SimpleNamespace(semantic_hash=str(index), files=("labels/data.parquet",)))
    external = SimpleNamespace(objects_root=root, verify=lambda identity: None)
    environment = SimpleNamespace(semantics=SimpleNamespace(semantics_hash="a" * 64))
    output = tmp_path / "output"
    _write_daily_causal_artifact(output, commits, external, plan, environment)
    _validate_label_row_group_boundaries(output)
    frame, metadata = _load_table(output, "labels", frame_budget=PandasFrameBudget(64 * 1024**2))
    assert len(frame) == 2
    assert metadata["semantics_hash"] == "a" * 64
    assert metadata["causal_plan"] == plan.to_dict()
    assert str(frame.label_end_time.dtype).endswith(", UTC]")
    assert len(list((output / "labels").glob("*.parquet"))) == 2


@pytest.mark.parametrize("kind,shape", [("feature", "daily"), ("label", "daily"), ("feature", "event"),
                                        ("feature", "scheduled"), ("label", "scheduled")])
def test_runtime_attaches_json_date_keys_to_arrow_date_output(tmp_path, monkeypatch, kind, shape):
    from research_pipeline.runtime import project_causal_execution
    from research_pipeline.runtime.contracts import ResourceBudget
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore

    payload = _daily(kind)
    payload["output_port"] = "features" if kind == "feature" else "labels"
    payload["key_columns"] = ["entity_id", "observation_session"] + (
        ["window_sessions", "feature_id"] if kind == "feature" else ["horizon_sessions"])
    payload["work_items"][0]["key_rows"] = [["A", "2024-01-08"] + (
        [2, "momentum"] if kind == "feature" else [1])]
    if shape == "event":
        payload["output_port"] = "signals"
        payload["key_columns"] = ["event_id"]
        payload["work_items"][0]["key_rows"] = [["2024-01-08:0"]]
    if shape == "scheduled":
        from research_pipeline.platform.daily_schedule import freeze_schedule
        del payload["work_items"]
        payload["daily_schedule"] = {
            "instruments": ["A"], "first_observation": "2024-01-05", "last_observation": "2024-01-05",
            "start_offset": -1 if kind == "feature" else 1, "end_offset": 1 if kind == "feature" else 2,
            "start_time": "15:00:00" if kind == "feature" else "09:30:00",
            "end_time": "09:30:00" if kind == "feature" else "15:00:00",
            "constant_axes": {"window_sessions": [2], "feature_id": ["momentum"]} if kind == "feature"
                             else {"horizon_sessions": [1]}, "key_order": list(range(len(payload["key_columns"])))}
        payload = freeze_schedule(payload, {})
    plan = parse_causal_plan(payload)
    identities = {"bars": {"2024-01": ["frozen-input"]}}
    trace = CausalReadTrace(plan, plan.work_items[0], source_partition_identities=identities)
    list(trace.wrap_input("bars", _iter).iter_batches())
    facts = trace.core_time_facts()
    if shape == "daily":
        assert facts["observation_session"][0].as_py() == date(2024, 1, 8)

    output = {"entity_id": ["A"], "observation_session": [date(2024, 1, 8)], "value": [0.02]}
    if kind == "feature":
        output.update(window_sessions=[2], feature_id=["momentum"])
    else:
        output.update(horizon_sessions=[1], label_end_time=[pd.Timestamp("2024-01-09T15:00:00+08:00")])
    if shape == "event":
        output = {"event_id": ["2024-01-08:0"], "value": [0.02]}
    output_path = tmp_path / "worker-output.parquet"
    pq.write_table(pa.table(output), output_path)
    if shape == "daily":
        assert pa.types.is_date32(pq.ParquetFile(output_path).schema_arrow.field("observation_session").type)
    artifact_type = "research.feature-set.v1" if kind == "feature" else "research.label.v1"
    worker_result = SimpleNamespace(
        causal_facts={"key_columns": list(plan.key_columns), "table": facts, "lineage": trace.lineage()},
        outputs=(SimpleNamespace(path=output_path, port=plan.output_port, artifact_type=artifact_type),), state=None,
        process_cleanup_status="complete",
    )
    monkeypatch.setattr(project_causal_execution, "_causal_inputs", lambda *args, **kwargs: (
        (), identities, {"bars": "Asia/Shanghai"}))
    monkeypatch.setattr(project_causal_execution, "execute_project_worker_attempt", lambda **kwargs: worker_result)
    token = SimpleNamespace(manifest=SimpleNamespace(operator_spec=SimpleNamespace(
        output_ports=(SimpleNamespace(port=plan.output_port, artifact_type=artifact_type),))))
    service = SimpleNamespace(
        project_parameters_by_node={"project": {"causal_plan": payload}},
        project_registry=SimpleNamespace(project_token_by_implementation=lambda identity: token),
    )
    external = ExternalArtifactStore(tmp_path / "external")
    budget = ResourceBudget(3 * 1024**3, 1, 1024**3, 60)
    work = tmp_path / "work"
    work.mkdir()
    context = SimpleNamespace(
        node=SimpleNamespace(node_id="project", implementation_id="fixture", configuration_hash="b" * 64),
        external_store=external,
        work_dir=work, effective_resource_budget=budget, fixed_clock="2024-01-11T00:00:00+08:00",
        root_seed=1703, process_slots=None, remaining_resource_budget=lambda: budget,
    )
    result = project_causal_execution.execute_project_causal_node(
        service, node_context=context, run_id="run", attempt_id="attempt",
        environment=SimpleNamespace(semantics=SimpleNamespace(semantics_hash="a" * 64)) if shape != "event" else SimpleNamespace(),
    )
    commit = result.values[plan.output_port].external_commit
    external.verify(commit.semantic_hash)
    root = external.objects_root / commit.semantic_hash
    if shape == "scheduled":
        frame, metadata = _load_table(root, plan.output_port, frame_budget=PandasFrameBudget(64 * 1024**2))
        assert list(frame.value) == [0.02]
        assert metadata["schedule_reference"] == {"node_id": "project", "configuration_hash": "b" * 64}
        assert metadata["causal_plan"] == plan.header()



def _raw_daily_runtime(tmp_path, monkeypatch, *, kind="feature", key_shape="daily",
                       session_type="date", with_semantics=True):
    """真实分钟分区与Worker进入核心提交，返回最终封口工件。"""
    from datetime import datetime, timedelta, timezone
    from research_pipeline.data_plane import PartitionedDatasetRef, inspect_parquet_partition
    from research_pipeline.extensions import (
        OperatorSpec, ParameterSpec, ParameterType, PortSpec,
        build_admitted_operator_registry, compile_project_operator_bundle, project_source_hash,
    )
    from research_pipeline.platform import canonical_json, typed_canonical_hash
    from research_pipeline.runtime import project_causal_execution
    from research_pipeline.runtime.contracts import ArtifactRef
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore
    from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
    from research_pipeline.runtime.project_operator_runtime import ProjectRuntimeInput
    from test_project_operator_causal_outputs import BUDGET as BASE_BUDGET

    budget = replace(BASE_BUDGET, memory_bytes=3 * 1024**3)
    from test_project_operator_partitioned_input import _write_month_days

    local = timezone(timedelta(hours=8))
    minute_root = tmp_path / "minutes"
    lineage = {"minute_asset_class": "cn_stock", "minute_session_policy_ref": "session.cn_stock.minute.v1",
               "interval_minutes": 1, "request_id": "raw_stock_minute"}
    partitions = tuple(inspect_parquet_partition(
        _write_month_days(minute_root, year=2023, month=month, days=count),
        allowed_root=minute_root, partition_key=f"2023-{month:02d}",
        logical_start=datetime(2023, month, 1, tzinfo=local),
        logical_end=datetime(2023, month + 1, 1, tzinfo=local), root_role="minute_data",
        source_kind="catalog_raw", sort_keys=("code", "dt"), lineage=lineage,
    ) for month, count in ((1, 1), (2, 2)))
    dataset = PartitionedDatasetRef(
        dataset_id="minute/daily-core-test", timestamp_field="dt", instrument_field="code",
        instruments=("000001.XSHE",), allowed_columns=("code", "dt", "volume"),
        partitions=partitions, lineage=lineage,
    )
    runtime_input = ProjectRuntimeInput.from_verified(
        ArtifactRef("bars", "data.minute-bars.1m.v1", dataset.reference_id, dataset.reference_id),
        canonical_json({"partitioned_dataset": dataset.to_dict(), "allowed_roots": {"minute_data": str(minute_root)},
                        "column_map": {"obs": "dt", "value": "volume"}}).encode(),
        typed_canonical_hash([part.schema_hash for part in partitions]),
    )
    keys = ["entity_id", "observation_session"] + (
        ["window_sessions", "feature_id"] if kind == "feature" else ["horizon_sessions"])
    if key_shape == "event":
        keys = ["event_id"]
    elif key_shape == "incomplete":
        keys = ["entity_id", "observation_session"]
    work_items = []
    for session, last in (("2023-02-01", "2023-01-31"), ("2023-02-02", "2023-02-01")):
        values = {"entity_id": "000001.XSHE", "observation_session": session,
                  "window_sessions": 2, "feature_id": "volume_sum", "horizon_sessions": 1, "event_id": session}
        if kind == "feature":
            start, end = "2023-01-01T09:30:00+08:00", last + "T15:00:00+08:00"
            decision = session + "T09:30:00+08:00"
            months = ["2023-01"] if last.startswith("2023-01") else ["2023-01", "2023-02"]
        else:
            decision = last + "T09:30:00+08:00"
            start, end = decision, session + "T15:00:00+08:00"
            months = ["2023-02"]
            values["observation_session"] = last
        work_items.append({"key_rows": [[values[key] for key in keys]], "decision_time": decision,
                           "window_start": start, "window_end": end, "source_partitions": {"bars": months}})
    plan = parse_causal_plan({
        "kind": kind, "output_port": "out", "key_columns": keys, "state_scope": "independent",
        "sources": [{"port": "bars", "request_id": "raw_stock_minute", "columns": ["obs", "value"],
                     "observation_column": "obs", "available_column": "obs"}], "work_items": work_items,
    })
    source = tmp_path / "source"
    source.mkdir()
    artifact_type = "research.feature-set.v1" if kind == "feature" else "research.label.v1"
    (source / "operator.py").write_text(f'''from datetime import date, datetime
import pyarrow as pa

def run(context, inputs, output_root):
    rows = [row for batch in inputs[0].iter_batches(columns=("obs", "value"), batch_size=113)
            for row in batch.to_pylist()]
    plan = context.parameters["causal_plan"]
    item = plan["work_items"][0]
    actual = max(row["obs"] for row in rows)
    output = [dict(zip(plan["key_columns"], key)) for key in item["key_rows"]]
    for row in output:
        if "observation_session" in row and "{session_type}" == "date":
            row["observation_session"] = date.fromisoformat(row["observation_session"])
        row["value"] = sum(value["value"] for value in rows)
        row["lineage_hash"] = "synthetic-minute-lineage"
        if "{kind}" == "feature":
            row.update(status="ok", observation_time=actual,
                       available_time=datetime.fromisoformat(item["decision_time"]))
        else:
            row.update(label_start_time=datetime.fromisoformat(item["decision_time"]), label_end_time=actual)
    table = pa.Table.from_pylist(output)
    return output_root.write_batches(port="out", artifact_type="{artifact_type}",
        relative_path="values.parquet", schema=table.schema, batches=table.to_batches())
''', encoding="utf-8")
    spec = OperatorSpec.build(
        operator_id=f"research.test.raw-daily-{kind}", operator_version="1.0.0",
        input_ports=(PortSpec("bars", "data.minute-bars.1m.v1"),), output_ports=(PortSpec("out", artifact_type),),
        parameters=(ParameterSpec("causal_plan", ParameterType.JSON),), strategy_roles=(),
        resource_profile=budget.to_dict(), determinism_mode="deterministic", seed_policy="none",
        code_hash=project_source_hash(source), pit_capabilities=("pit.as_of.v1",),
    )
    builtin = build_mainline_operator_registry()
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=tmp_path / "bundles", project_id="raw-daily-core-test",
        operator_spec=spec, entry_module="operator", entry_function="run",
        dependency_lock={"pyarrow": pa.__version__}, registered_operator_specs=builtin.operator_specs,
    )
    registry = build_admitted_operator_registry((bundle,), builtin_registry=builtin)
    token = registry.project_token(spec.operator_id, spec.operator_version)
    identities = {"bars": {part.partition_key: [typed_canonical_hash(part.to_dict())] for part in partitions}}
    monkeypatch.setattr(project_causal_execution, "_causal_inputs", lambda *args, **kwargs: (
        (runtime_input,), identities, {"bars": "Asia/Shanghai"}))
    external = ExternalArtifactStore(tmp_path / "external")
    work = tmp_path / "work"
    work.mkdir()
    context = SimpleNamespace(
        node=SimpleNamespace(node_id="project", implementation_id=token.implementation_id),
        external_store=external, work_dir=work, effective_resource_budget=budget,
        fixed_clock="2023-02-03T16:00:00+08:00", root_seed=1703, process_slots=None,
        remaining_resource_budget=lambda: budget,
    )
    service = SimpleNamespace(project_parameters_by_node={"project": {"causal_plan": plan.to_dict()}},
                              project_registry=registry)
    environment = SimpleNamespace(semantics=SimpleNamespace(semantics_hash="a" * 64)) if with_semantics else SimpleNamespace()
    result = project_causal_execution.execute_project_causal_node(
        service, node_context=context, run_id="raw-daily-run", attempt_id="raw-daily-attempt", environment=environment,
    )
    commit = result.values["out"].external_commit
    external.verify(commit.semantic_hash)
    return external.objects_root / commit.semantic_hash, commit, plan, identities


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_raw_minute_public_daily_output_reaches_model_loader(tmp_path, monkeypatch, kind):
    root, commit, plan, identities = _raw_daily_runtime(tmp_path, monkeypatch, kind=kind)
    name = "features" if kind == "feature" else "labels"
    frame, metadata = _load_table(root, name, frame_budget=PandasFrameBudget(64 * 1024**2))
    assert len(frame) == 2
    assert frame.value.tolist() == [24000., 48000.]
    assert len(list((root / name).glob("*.parquet"))) == 2
    assert metadata["semantics_hash"] == "a" * 64
    assert metadata["causal_plan"] == plan.to_dict()
    assert metadata["table_hash_modes"][name] == "parquet-files-v1"
    assert metadata["row_counts"][name] == 2
    assert str(frame.decision_time.dtype).endswith(", UTC]")
    assert all(pa.types.is_date(pq.ParquetFile(root / path).schema_arrow.field("observation_session").type)
               for path in commit.files if path.endswith(".parquet"))
    if kind == "feature":
        # 第二决定日的同月未来分钟存在于源分区，但没有进入值或核心时间事实。
        assert frame.max_source_observation_time.tolist() == list(pd.to_datetime([
            "2023-01-01T15:00:00+08:00", "2023-02-01T15:00:00+08:00"]))
        assert frame.max_source_available_time.tolist() == frame.max_source_observation_time.tolist()
        assert set(frame.iloc[1].source_partition_ids) == {
            value for month in ("2023-01", "2023-02") for value in identities["bars"][month]}
        assert all(frame.max_source_available_time <= frame.decision_time)
    else:
        assert frame.available_time.tolist() == list(pd.to_datetime([
            "2023-02-01T15:00:00+08:00", "2023-02-02T15:00:00+08:00"]))
        assert str(frame.label_start_time.dtype).endswith(", UTC]")
        assert str(frame.label_end_time.dtype).endswith(", UTC]")
        _validate_label_row_group_boundaries(root)


@pytest.mark.parametrize("key_shape,session_type,with_semantics", [
    ("event", "date", True), ("event", "date", False),
    ("daily", "date", False), ("daily", "string", True), ("incomplete", "date", True),
])
def test_raw_minute_non_daily_runtime_keeps_plain_output(
    tmp_path, monkeypatch, key_shape, session_type, with_semantics,
):
    root, commit, plan, identities = _raw_daily_runtime(
        tmp_path, monkeypatch, key_shape=key_shape, session_type=session_type, with_semantics=with_semantics,
    )
    assert not (root / "artifact-metadata.json").exists()
    assert tuple(commit.files) == ("out/data.parquet",)
    table = pq.ParquetFile(root / "out/data.parquet").read()
    assert table.num_rows == 2
    assert table["value"].to_pylist() == [24000., 48000.]
    assert set(("decision_time", "max_source_observation_time", "max_source_available_time",
                "source_partition_ids")) <= set(table.schema.names)


def test_daily_time_output_still_requires_research_semantics(tmp_path):
    from research_pipeline.runtime.errors import RuntimeIntegrityError

    plan = parse_causal_plan(_daily())
    with pytest.raises(RuntimeIntegrityError, match="冻结 ResearchSemantics"):
        _write_daily_causal_artifact(tmp_path / "output", [], SimpleNamespace(), plan, SimpleNamespace())


@pytest.mark.parametrize("kind", ["feature", "label"])
@pytest.mark.parametrize("rule", ["next_session_open", "session_open", "business_effective_date"])
@pytest.mark.parametrize("batch_size", [3, 8192])
def test_repeated_dates_preserve_row_order_and_full_time_lineage(kind, rule, batch_size):
    """重复且交错的日期只共享时间计算，所有证券行仍按原序交付。"""
    payload = _daily(kind)
    payload["sources"][0]["daily_time"]["rule"] = rule
    plan = parse_causal_plan(payload)
    dates = pa.array([date(2024, 1, day) for day in (8, 4, 5, 4, 9, 5, 8, 9)])
    results = []
    for time_values in (dates, dates.cast(pa.timestamp("ns"))):
        table = pa.table({"date": time_values, "value": list(range(len(dates)))})

        def source_iter(*, columns, partition_ids, batch_size):
            for batch in table.select(columns).to_batches(max_chunksize=batch_size):
                yield "2024-01", batch

        trace = CausalReadTrace(plan, plan.work_items[0])
        delivered = pa.Table.from_batches(list(trace.wrap_input("bars", source_iter).iter_batches(
            columns=["value"], batch_size=batch_size)))
        results.append((delivered, trace.lineage(), trace.core_time_facts()))
    assert results[0][0].equals(results[1][0])
    assert results[0][1] == results[1][1]
    assert results[0][2].equals(results[1][2])


def test_mixed_windows_physical_pushdown_and_exact_delivery(tmp_path):
    from research_pipeline.platform.daily_schedule import freeze_schedule
    from research_pipeline.runtime.project_causal_worker import _source_window_row_groups

    plan = _daily()
    del plan["work_items"]
    days = pd.bdate_range("2024-01-02", periods=63).strftime("%Y-%m-%d").tolist()
    base = plan["sources"][0]
    clocks = dict(st="business_effective_date", bars="next_session_open",
                  factor="next_session_open", opening="session_open")
    plan["sources"] = [{**base, "request_id": k, "port": k,
                        "daily_time": {**base["daily_time"], "sessions": days, "rule": v}}
                       for k, v in clocks.items()]
    plan["key_columns"] = ["entity_id", "observation_session", "window_sessions", "feature_id"]
    windows = {"st": dict(start_offset=0, end_offset=0, start_time="00:00:00"),
               "factor": dict(start_offset=0, end_offset=0),
               "opening": dict(start_offset=1, end_offset=1, start_time="09:30:00", end_time="09:30:00")}
    plan["daily_schedule"] = dict(first_observation=days[60], last_observation=days[60],
        membership_request_id="bars", start_offset=-60, end_offset=0, source_windows=windows,
        start_time="15:00:00", end_time="15:00:00", key_order=[0, 1, 2, 3],
        constant_axes=dict(window_sessions=[61], feature_id=["x"]))
    members = {"bars": {days[60]: {"A"}, days[61]: {"B"}}}
    parsed = parse_causal_plan(freeze_schedule(plan, members))
    item = parsed.work_items[0]
    assert item.key_rows[0][0] == "A"
    assert parse_causal_plan(parsed.to_dict()) == parsed
    table = pa.table({"date": [date.fromisoformat(day) for day in days], "value": range(len(days))})
    pq.write_table(table, tmp_path / "days", row_group_size=1)
    trace = CausalReadTrace(parsed, item)
    with pq.ParquetFile(tmp_path / "days") as parquet:
        for source in parsed.sources:
            port = source.port
            expected = list(range(61)) if port == "bars" else [61 if port == "opening" else 60]
            groups = _source_window_row_groups(parquet, source, item.source_partitions[port], None, item)
            assert groups == expected
            assert sum(len(b) for b in parquet.iter_batches(row_groups=groups)) == len(expected)

            def unfiltered(*, columns, partition_ids, batch_size):
                for i, day in enumerate(days[:-1]):
                    if day[:7] in partition_ids:
                        yield day[:7], table.slice(i, 1).to_batches()[0]

            batches = list(trace.wrap_input(port, unfiltered).iter_batches())
            assert pa.Table.from_batches(batches)["value"].to_pylist() == expected
    for port, end in [("unknown", 0), ("st", 2), ("opening", 1), ("factor", 1)]:
        bad = dict(start_offset=0, end_offset=end, start_time="00:00:00",
                   end_time="09:30:00" if port == "factor" else "15:00:00")
        plan["daily_schedule"]["source_windows"] = {**windows, port: bad}
        with pytest.raises(CausalTimeContractError):
            freeze_schedule(plan, members)


def test_scheduled_publications_freeze_natural_days_and_reject_key_or_label(tmp_path):
    from research_pipeline.platform.daily_schedule import PUBLICATION, freeze_schedule
    from research_pipeline.runtime.project_causal_worker import _direct_window_filters, _source_window_row_groups

    plan = _daily()
    del plan["work_items"]
    days = ["2024-09-27", "2024-09-30", "2024-10-08", "2024-10-09"]
    bars = plan["sources"][0]
    bars["daily_time"]["sessions"] = days
    plan["sources"].append(dict(bars, request_id="events", port="events",
                                daily_time=dict(bars["daily_time"], rule=PUBLICATION)))
    plan["key_columns"] = ["entity_id", "observation_session", "window_sessions", "feature_id"]
    rule = plan["daily_schedule"] = dict(
        first_observation=days[1], last_observation=days[1], membership_request_id="prices",
        start_offset=0, end_offset=0, start_time="15:00:00", end_time="15:00:00",
        key_order=[0, 1, 2, 3], constant_axes=dict(window_sessions=[1], feature_id=["x"]),
        source_windows={"events": {"publication_start": "2024-09-28"}})
    members = {"prices": {days[1]: {"A"}}}
    parsed = parse_causal_plan(freeze_schedule(plan, members))
    item = parsed.work_items[0]
    assert item.source_partitions["events"] == ("2024-09", "2024-10")
    source = next(s for s in parsed.sources if s.port == "events")
    dates = [date(2024, 9, 27), date(2024, 9, 28), date(2024, 10, 6), date(2024, 10, 7), date(2024, 10, 8)]
    table = pa.table({"date": dates, "value": list(range(len(dates)))})
    filters = _direct_window_filters(table, source, item, None)
    assert [f.value for f in filters] == [dates[1], dates[3]]
    pq.write_table(table, tmp_path / "events", row_group_size=1)
    with pq.ParquetFile(tmp_path / "events") as parquet:
        assert _source_window_row_groups(parquet, source, item.source_partitions["events"], None, item) == [1, 2, 3]

    def batches(**kwargs):
        for i, day in enumerate(dates):
            yield day.isoformat()[:7], table.slice(i, 1).to_batches()[0]

    trace = CausalReadTrace(parsed, item)
    delivered = list(trace.wrap_input("events", batches).iter_batches())
    assert pa.Table.from_batches(delivered)["value"].to_pylist() == [1, 2, 3]
    assert trace.core_time_facts()["max_source_available_time"][0].as_py() == pd.Timestamp("2024-10-08T09:30:00+08:00")
    for clock in ("09:30:00", "15:00:00"):
        later = replace(item, decision_time=pd.Timestamp(f"2024-10-08T{clock}+08:00"),
                        window_end=pd.Timestamp("2024-10-08T09:30:00+08:00"), source_windows={})
        trace = CausalReadTrace(parsed, later)
        same_day = list(trace.wrap_input("events", batches).iter_batches())
        assert pa.Table.from_batches(same_day)["value"].to_pylist() == [1, 2, 3]
    for change in (dict(membership_request_id="events"), dict(presence_request_id="events"),
                   dict(source_windows={}), dict(source_windows={"events": {"publication_start": days[2]}})):
        with pytest.raises(CausalTimeContractError):
            freeze_schedule(dict(plan, daily_schedule=dict(rule, **change)), members)
    with pytest.raises(CausalTimeContractError, match="公告"):
        freeze_schedule(dict(plan, kind="label", daily_schedule=dict(rule, start_offset=1, end_offset=1)), members)
