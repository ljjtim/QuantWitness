"""日频日期绑定、可见边界及模型交接验收，不连接数据库。"""

from dataclasses import replace
from datetime import date
import json
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane.query_ir import DateRangeV1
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
    facts = trace.core_time_facts()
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
            assert trace.core_time_facts().available_time.iloc[0] == pd.Timestamp("2024-01-10T09:30:00+08:00")


def test_label_matures_at_next_session_after_last_observation():
    plan = parse_causal_plan(_daily("label"))
    trace = CausalReadTrace(plan, plan.work_items[0])
    assert pa.Table.from_batches(list(trace.wrap_input("bars", _iter).iter_batches()))["value"].to_pylist() == [8., 9.]
    assert trace.core_time_facts().available_time.iloc[0] == pd.Timestamp("2024-01-10T09:30:00+08:00")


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


def test_direct_schedule_requires_original_source(tmp_path):
    from research_pipeline.application.daily_schedule import verify_schedule_sources
    from research_pipeline.application.research_plan import _database_fingerprint

    path = tmp_path / "source"
    path.write_bytes(b"one")
    facts = {"database": str(path), **_database_fingerprint(path)}
    node = SimpleNamespace(parameters={"causal_plan": {"source_files": {"source": facts}}})
    args = SimpleNamespace(data_db=path, source_db=())
    verify_schedule_sources(SimpleNamespace(nodes=(node,)), args)
    path.write_bytes(b"changed")
    with pytest.raises(ValueError, match="重新准入"):
        verify_schedule_sources(SimpleNamespace(nodes=(node,)), args)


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
        pd.DataFrame({"label_end_time": [pd.Timestamp(f"2024-01-{day:02d}T15:00:00+08:00")],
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
    facts = json.loads(trace.core_time_facts().to_json(orient="records", date_format="iso"))
    if shape == "daily":
        assert facts[0]["observation_session"] == "2024-01-08"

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
        causal_facts={"key_columns": list(plan.key_columns), "records": facts, "lineage": trace.lineage()},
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
    assert metadata["table_hash_modes"][name] == "partition-records-v1"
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
    pd.testing.assert_frame_equal(results[0][2], results[1][2])
