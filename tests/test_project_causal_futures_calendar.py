"""期货正式因果分钟链使用项目冻结日历；全部输入为合成Parquet。"""
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timedelta
import json
from types import SimpleNamespace as NS

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from research_pipeline.application.research_plan import _admit_minute_scan_plans
from research_pipeline.application.research_plan_store import validate_minute_scan_plans
from research_pipeline.data_plane.minute_scan import (
    FUTURES_MINUTE_COLUMNS, MinuteScanPlan, build_minute_partitioned_dataset,
)
from research_pipeline.data_plane.query_ir import UniverseSelection, SortKey
from research_pipeline.domain.minute_scope_input import write_minute_scope_input, load_minute_scope_input
from research_pipeline.domain.session_calendar import SessionPolicyBundle, SessionCalendarError
from research_pipeline.domain.minute_rule_snapshots import MinuteRuleSnapshotBundle
from research_pipeline.packages.minute_scope_admission import validate_minute_scope_graph
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.project_causal_contract import CausalSource
from research_pipeline.runtime.adapters.common import ResearchRunEnvironment
from research_pipeline.runtime.contracts import ArtifactRef
from research_pipeline.runtime.project_causal_execution import prepare_causal_minute_input
from research_pipeline.runtime.project_causal_minute import build_causal_minute_descriptor
from research_pipeline.runtime.project_operator_worker import _load_input
from test_lean_futures_inputs import futures_scope, seal, AG
from test_query_ir_time_ranges import _minute_query


CODE = "AG2512.XSGE"
START = "2025-11-03T21:00:00+08:00"
END = "2025-11-05T15:01:00+08:00"


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import duckdb
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: pytest.fail("本组测试禁止数据库连接"))


def _shift(value):
    if isinstance(value, str):
        if value == AG:
            return CODE
        try:
            day = date.fromisoformat(value[:10]) + (date(2025, 11, 4) - date(2024, 1, 3))
        except ValueError:
            return value
        return day.isoformat() + value[10:]
    if isinstance(value, list):
        return [_shift(item) for item in value]
    if isinstance(value, dict):
        return {key: _shift(item) for key, item in value.items()}
    return value


def _scope(root, *, future_only=False, revised=False, name="market"):
    original = futures_scope()
    calendar = original.calendar.to_dict()
    policy = _shift(deepcopy(next(row for row in calendar["policies"] if row["instrument"]["instrument_id"] == AG)))
    policy["policy_id"] = "fixture.custom-futures-session"
    policy["instrument"]["metadata_hash"] = typed_canonical_hash({"fixture": CODE})
    if future_only:
        policy["available_at"] = "2025-11-03T22:00:00+08:00"
    calendar["policies"] = [policy]
    first = seal(calendar, SessionPolicyBundle)
    if revised:
        later = deepcopy(policy)
        later.update(revision=2, previous_policy_hash=first.policies[0].policy_hash,
                     available_at="2025-11-04T19:00:00+08:00")
        later["segments"][0]["start_time"] = "20:00:00"
        calendar["policies"].append(later)
    calendar = seal(calendar, SessionPolicyBundle)
    raw = original.rules.to_dict()
    raw["instruments"] = [policy["instrument"]]
    raw["rules"] = [_shift(row) for row in raw["rules"] if row["instrument_id"] == AG]
    for row in raw["rules"]:
        if row["rule_id"].endswith(".session.v1"):
            row["parameters"]["session_policy_id"] = policy["policy_id"]
    for source in raw["sources"]:
        if source["source_kind"] == "repository_snapshot":
            source["locator"] = "fixture://custom-calendar#" + calendar.bundle_hash
    rules = seal(raw, MinuteRuleSnapshotBundle)
    reference = write_minute_scope_input(root, name=name, calendar=calendar, rules=rules)
    return load_minute_scope_input(root, reference)


def _query():
    return replace(_minute_query(start_at=START, end_at=END, as_of=END),
        dataset_id="cn_futures.minute_bar", field_ids=("code", "dt", "volume"),
        universe=UniverseSelection((CODE,)), sort=(SortKey("code"), SortKey("dt")))


def _recipe(reference, kind="feature"):
    parameters = dict(request_ids=["prices"], max_source_bytes=100_000_000,
        max_batch_bytes=1_000_000, max_returned_rows=100,
        scope_binding_hash="0" * 64)
    causal = dict(kind=kind, output_port="out",
        key_columns=["event_id"] if kind == "feature" else ["event_id", "relative_session"],
        state_scope="independent", sources=[dict(port="bars", request_id="prices",
            columns=["volume", "dt"], observation_column="dt", available_column="dt")],
        work_items=[dict(key_rows=[["A"]] if kind == "feature" else [["A", 1]],
            decision_time=END if kind == "feature" else START,
            window_start=START, window_end=END, source_partitions={"bars": ["2025-11"]})])
    feature = dict(causal_plan=causal)
    if reference is not None:
        feature["minute_scope"] = dict(reference)
    return NS(nodes=(NS(node_id="scan", operator_id="data.minute.scan", parameters=parameters, inputs=()),
        NS(node_id="project", operator_id="fixture.causal", parameters=feature,
           inputs=(NS(input_port="bars", source_node_id="scan"),))))


def _scan(root, scope, recipe):
    path = root / "futures/year=2025/month=11/data.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    stamps = [datetime(2025, 11, 3, 21, 1), datetime(2025, 11, 4, 0, 1),
              datetime(2025, 11, 4, 9, 31), datetime(2025, 11, 4, 21, 1)]
    values = {column: [1.0] * len(stamps) for column in FUTURES_MINUTE_COLUMNS}
    values.update(code=[CODE] * len(stamps), dt=stamps)
    pq.write_table(pa.table(values), path)
    admitted = NS(query=_query(), plan_hash="a" * 64, minute_asset_class="cn_future",
        minute_session_policy_ref="session.cn_futures.minute.v1", minute_quality_policy_refs=("quality.minute",),
        minute_capability_manifest_hash=dict(scope.calendar.capability_binding)["minute_capability_manifest_hash"],
        minute_timestamp_role="completed_bar_end", minute_timestamp_storage="naive_local_wall_clock",
        minute_bar_interval="1m", minute_timezone="Asia/Shanghai",
        columns=tuple((name, name) for name in ("code", "dt", "volume")),
        field_types=(("code", "string"), ("dt", "timestamp[us]"), ("volume", "float64")))
    recipe.nodes[0].parameters["scope_binding_hash"] = admitted.minute_capability_manifest_hash
    plans = _admit_minute_scan_plans(recipe, {"prices": admitted}, minute_data_root=root)
    return admitted, plans["prices"]


def _descriptor(root, scope, recipe):
    admitted, scan = _scan(root / "raw", scope, recipe)
    dataset = build_minute_partitioned_dataset(scan)
    context = NS(inputs={"bars": NS(artifact_ref=ArtifactRef(
        "bars", "data.minute-bars.1m.v1", dataset.reference_id, dataset.reference_id))})
    environment = ResearchRunEnvironment(plan_root=root, manifest={}, admitted_plans={"prices": admitted},
        database=None, source_databases={}, minute_data_root=root / "raw", holdout_ledger_anchor=root,
        node_parameters={}, semantics=None, fixed_clock=END, root_seed=0, workers=1,
        resource_timeout_seconds=None, strategy_spec_hashes={}, minute_scope_inputs={scope.reference["name"]: scope},
        minute_scan_plans={"prices": scan})
    source = CausalSource("bars", "prices", ("volume", "dt"), "dt", "dt")
    item, identities, timezone = prepare_causal_minute_input(context, environment, source,
        dataset.to_dict(), admitted, partition_ids=["2025-11"], minute_scope=scope.reference)
    descriptor = build_causal_minute_descriptor(item, invocation={"run_id": "run", "attempt_id": "attempt"},
        partition_ids=["2025-11"])
    return descriptor, item, identities, scan


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_independent_futures_causal_preparation_requires_own_scope(tmp_path, kind):
    scope = _scope(tmp_path)
    recipe = _recipe(scope.reference, kind)
    validate_minute_scope_graph(recipe, {"prices": _query()}, scope_inputs={"market": scope})
    recipe.nodes[1].parameters.pop("minute_scope")
    with pytest.raises(ValueError, match="必须显式声明 minute_scope"):
        validate_minute_scope_graph(recipe, {"prices": _query()}, scope_inputs={"market": scope})


def test_preparation_rejects_future_only_calendar_and_incomplete_dates(tmp_path):
    scope = _scope(tmp_path, future_only=True)
    with pytest.raises(SessionCalendarError, match="可见版本缺失"):
        validate_minute_scope_graph(_recipe(scope.reference), {"prices": _query()}, scope_inputs={"market": scope})
    scope = _scope(tmp_path / "complete")
    query = replace(_query(), time_range=replace(_query().time_range,
        end_at=datetime.fromisoformat("2025-11-10T15:00:00+08:00")), as_of="2025-11-10T15:00:00+08:00")
    with pytest.raises(SessionCalendarError, match="日期覆盖缺失"):
        validate_minute_scope_graph(_recipe(scope.reference), {"prices": query}, scope_inputs={"market": scope})


def test_scan_v2_freezes_scope_and_rejects_rebinding_and_v1(tmp_path):
    scope = _scope(tmp_path)
    recipe = _recipe(scope.reference)
    admitted, scan = _scan(tmp_path / "raw", scope, recipe)
    loaded = MinuteScanPlan.from_dict(json.loads(json.dumps(scan.to_dict())))
    assert loaded == scan and loaded.minute_scope == scope.reference
    dataset = build_minute_partitioned_dataset(loaded)
    assert dataset.lineage["minute_scope"] == scope.reference
    assert dataset.lineage["minute_session_bundle_hash"] == scope.calendar.bundle_hash
    assert dataset.lineage["minute_timezone"] == "Asia/Shanghai"
    wrong = {**scope.reference, "name": "other"}
    with pytest.raises(ValueError, match="准入请求或预算不一致"):
        validate_minute_scan_plans(recipe, {"prices": admitted}, {"prices": replace(scan, minute_scope=wrong)})
    with pytest.raises(ValueError, match="version 不受支持"):
        MinuteScanPlan.from_dict({**scan.to_dict(), "contract_version": "minute-scan-plan-v1"})


@pytest.mark.parametrize("aware", [False, True])
def test_worker_uses_project_policy_revision_and_source_wall_clock_for_night(tmp_path, monkeypatch, aware):
    scope = _scope(tmp_path, revised=True)
    descriptor, _, _, _ = _descriptor(tmp_path, scope, _recipe(scope.reference))
    if aware:
        from research_pipeline.data_plane import inspect_parquet_partition, PartitionedDatasetRef
        from zoneinfo import ZoneInfo
        from research_pipeline.platform import typed_canonical_hash

        part = descriptor["partitions"][0]
        dataset = PartitionedDatasetRef.from_dict(part["dataset"])
        original_part = dataset.partitions[0]
        path = tmp_path / "raw" / original_part.relative_path
        table = pq.ParquetFile(path).read()
        times = pa.array([value.replace(tzinfo=ZoneInfo("Asia/Shanghai")) for value in table["dt"].to_pylist()],
                         type=pa.timestamp("us", tz="UTC"))
        table = table.set_column(table.schema.get_field_index("dt"), "dt", times)
        pq.write_table(table, path)
        changed = inspect_parquet_partition(path, allowed_root=tmp_path / "raw", partition_key="2025-11",
            logical_start=original_part.logical_start, logical_end=original_part.logical_end,
            root_role=original_part.root_role, source_kind=original_part.source_kind,
            sort_keys=original_part.sort_keys, lineage=original_part.lineage)
        dataset = replace(dataset, partitions=(changed,))
        part.update(dataset=dataset.to_dict(), supervisor_verified_partition_id=typed_canonical_hash(changed.to_dict()))
    from research_pipeline.domain.session_calendar import SessionCalendarResolver
    selected = []
    original = SessionCalendarResolver.resolve_completed_bar_end

    def observe(self, instrument, bar_end, *, policy_revision):
        session = original(self, instrument, bar_end, policy_revision=policy_revision)
        selected.append((bar_end.isoformat(), session.session_id, session.trading_date))
        return session

    monkeypatch.setattr(SessionCalendarResolver, "resolve_completed_bar_end", observe)
    group = _load_input(descriptor, attempt_root=tmp_path, run_id="run", attempt_id="attempt",
                        expected_minute_scope=scope.reference)
    batches = list(group.iter_partition_batches(columns=("dt", "volume"), partition_ids=("2025-11",), batch_size=2))
    group.assert_complete()
    assert sum(batch.num_rows for _, batch in batches) == 4
    assert selected[0][0] == "2025-11-03T13:01:00+00:00"
    assert selected[0][2] == selected[1][2] == date(2025, 11, 4)
    assert all("@1:" in row[1] for row in selected[:3])
    assert "@2:" in selected[-1][1]
    assert all("fixture.custom-futures-session" in row[1] for row in selected)


def test_worker_rejects_scope_changed_independently_of_frozen_node(tmp_path):
    scope = _scope(tmp_path)
    descriptor, _, _, _ = _descriptor(tmp_path, scope, _recipe(scope.reference))
    for expected in (None, {**scope.reference, "name": "different"}):
        with pytest.raises(ValueError, match="minute_scope_missing|session_bundle_mismatch"):
            _load_input(descriptor, attempt_root=tmp_path, run_id="run", attempt_id="attempt", expected_minute_scope=expected)
    part = descriptor["partitions"][0]
    part["minute_scope_input"]["reference"]["calendar_hash"] = "f" * 64
    with pytest.raises(ValueError, match="session_bundle_mismatch"):
        _load_input(descriptor, attempt_root=tmp_path, run_id="run", attempt_id="attempt", expected_minute_scope=scope.reference)


def test_worker_rechecks_actual_calendar_and_does_not_read_rule_tables(tmp_path, monkeypatch):
    scope = _scope(tmp_path)
    descriptor, _, _, _ = _descriptor(tmp_path, scope, _recipe(scope.reference))
    from research_pipeline.domain.minute_rule_snapshots import MinuteRuleSnapshotError

    # 日历策略和其他表的解码入口不同，统一观察实际打开的文件。
    original = pq.ParquetFile
    read = []

    def record(path, *args, **kwargs):
        read.append(path.name)
        return original(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pq, "ParquetFile", record)
        _load_input(descriptor, attempt_root=tmp_path, run_id="run", attempt_id="attempt", expected_minute_scope=scope.reference)
    assert set(read) == {"instruments.parquet", "segments.parquet", "policies.parquet"}
    path = tmp_path / "minute-scopes/market/policies.parquet"
    table = pq.ParquetFile(path).read()
    rows = table.to_pylist()
    rows[0]["available_at"] = "2025-11-05T00:00:00+08:00"
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
    with pytest.raises(MinuteRuleSnapshotError, match="冻结分钟输入日历文件摘要不一致"):
        _load_input(descriptor, attempt_root=tmp_path, run_id="run", attempt_id="attempt", expected_minute_scope=scope.reference)


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_real_futures_feature_label_bundle_consumes_frozen_calendar(tmp_path, kind):
    from research_pipeline.extensions import ParameterSpec, ParameterType
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
    from research_pipeline.runtime.project_operator_runtime import ProjectRuntimeInput
    from test_project_operator_causal_outputs import _registry, BUDGET

    scope = _scope(tmp_path)
    recipe = _recipe(scope.reference, kind)
    _, item, identities, _ = _descriptor(tmp_path, scope, recipe)
    causal = deepcopy(recipe.nodes[1].parameters["causal_plan"])
    causal["sources"][0].update(columns=["value", "obs"], observation_column="obs", available_column="obs")
    payload = json.loads(item.content)
    payload["column_map"] = {"value": "volume", "obs": "dt"}
    item = ProjectRuntimeInput.from_verified(item.artifact, json.dumps(payload).encode(), item.schema_hash)
    registry = _registry(tmp_path / "bundle", kind, input_type="data.minute-bars.1m.v1",
        extra_parameters=(ParameterSpec("minute_scope", ParameterType.JSON),))
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(registry=registry,
        implementation_id=next(iter(registry.implementation_identities)), node_id="project",
        run_id="run", attempt_id="attempt", attempt_root=attempt, inputs=(item,),
        parameters={"causal_plan": causal, "minute_scope": dict(scope.reference)},
        fixed_clock=END, root_seed=0, budget=BUDGET,
        causal_context={"plan": causal, "inherited_lineage": [],
                        "partition_identities": {"bars": identities}, "source_timezones": {"bars": "Asia/Shanghai"}})
    rows = pq.ParquetFile(result.outputs[0].path).read().to_pylist()
    assert rows[0]["value"] == (4.0 if kind == "feature" else 0.0)
    assert result.causal_facts["lineage"]


@pytest.mark.parametrize("kind,declare_scope", [("feature", True), ("label", True), ("feature", False)])
def test_formal_preparation_validates_real_bundle_scope_before_catalog(tmp_path, monkeypatch, kind, declare_scope):
    from research_pipeline.application import research_plan
    from research_pipeline.extensions import ParameterSpec, ParameterType, build_admitted_operator_registry
    from research_pipeline.packages import load_research_package
    from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
    from observation_package_support import copy_observation_package
    from test_project_operator_causal_outputs import _registry
    from test_project_causal_package import _research_semantics

    root = copy_observation_package(tmp_path / "package")
    scope = _scope(root)
    specification = root / "spec/research.yaml"
    spec = yaml.safe_load(specification.read_text(encoding="utf-8"))
    spec.update(as_of=END, fixed_clock="2025-11-06T00:00:00+08:00", research_semantics=_research_semantics().to_dict())
    bundles = []
    for causal_kind in ("feature", "label"):
        recipe = _recipe(scope.reference, causal_kind)
        request_id = f"prices_{causal_kind}"
        recipe.nodes[1].parameters["causal_plan"]["sources"][0]["request_id"] = request_id
        spec["requests"].append(dict(request_id=request_id, dataset_id="cn_futures.minute_bar", dataset_version=2,
            field_ids=["code", "dt", "volume"], purpose=causal_kind,
            time_range=dict(contract_version="instant-range-v2", start_at=START, end_at=END, timezone="Asia/Shanghai"),
            universe=dict(instruments=[CODE], snapshot_id=None), filters=[],
            sort=[dict(field_id="code", descending=False), dict(field_id="dt", descending=False)],
            budget=dict(max_rows=100, max_bytes=1_000_000, batch_size=2), adjustment="raw", limit=None))
        params = recipe.nodes[0].parameters
        params.update(request_ids=[request_id],
            scope_binding_hash=dict(scope.calendar.capability_binding)["minute_capability_manifest_hash"],
            availability_policy_ref="available.minute.completed_bar.v1")
        project_id = f"project_{causal_kind}"
        spec["graph"]["nodes"].extend([
            dict(node_id=f"scan_{causal_kind}", operator_id="data.minute.scan", operator_version="1.0.0", inputs=[], parameters=params, strategies=[]),
            dict(node_id=project_id, operator_id=f"research.test.causal-{causal_kind}", operator_version="1.0.0",
                inputs=[dict(input_port="bars", source_node_id=f"scan_{causal_kind}", source_output_port="minute_1m")],
                parameters=recipe.nodes[1].parameters, strategies=[]),
        ])
        spec["result"]["tables"].append(dict(table_id=project_id, role="diagnostic", source_node_id=project_id,
            source_port="out", artifact_type="research.feature-set.v1" if causal_kind == "feature" else "research.label.v1",
            schema_id=f"research.test.causal-{causal_kind}.v1", path_prefix="out"))
        bundles.append(_registry(tmp_path / "bundle" / causal_kind, causal_kind,
            input_type="data.minute-bars.1m.v1", return_bundle=True, project_id="futures-causal-prepare",
            extra_parameters=(ParameterSpec("minute_scope", ParameterType.JSON),)
            if declare_scope or causal_kind != kind else ()))
    specification.write_text(yaml.safe_dump(spec, allow_unicode=True, sort_keys=False), encoding="utf-8")
    registry = build_admitted_operator_registry(tuple(bundles), builtin_registry=build_mainline_operator_registry())
    package = load_research_package(root)

    class ReachedCatalog(Exception):
        pass

    def stop_before_data(*args, **kwargs):
        raise ReachedCatalog("声明及完整日历准备已完成，未打开来源")

    monkeypatch.setattr(research_plan, "load_compiled_catalog", stop_before_data)
    expected = ReachedCatalog if declare_scope else ValueError
    with pytest.raises(expected, match="日历准备已完成" if declare_scope else "参数|minute_scope"):
        research_plan._execute_operator_graph(NS(catalog_lock=tmp_path / "catalog"), package, registry, {})


def _ordinary_recipe(reference):
    recipe = _recipe(reference)
    return NS(nodes=(recipe.nodes[0],
        NS(node_id="resample", operator_id="research.bars.minute_resample", parameters=dict(
            minute_scope=dict(reference), interval_minutes=1,
            session_policy_ref="session.cn_futures.minute.v1"),
           inputs=(NS(input_port="minute_1m", source_node_id="scan"),)),
        NS(node_id="project", operator_id="research.test.partitioned-project", parameters=dict(minute_scope=dict(reference)),
           inputs=(NS(input_port="bars", source_node_id="resample"),))))


@pytest.mark.parametrize("wrong_scope", [False, True])
def test_ordinary_scan_resample_project_runs_real_worker_with_environment_scope(tmp_path, wrong_scope):
    from research_pipeline.extensions import ParameterSpec, ParameterType
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    from research_pipeline.runtime.operator_runtime import RuntimeNodeContext, OperatorRuntimeContext
    from research_pipeline.runtime.adapters import minute_data
    from test_project_operator_partitioned_input import _registry, BUDGET

    scope = _scope(tmp_path)
    recipe = _ordinary_recipe(scope.reference)
    validate_minute_scope_graph(recipe, {"prices": _query()}, scope_inputs={"market": scope})
    admitted, scan = _scan(tmp_path / "raw", scope, recipe)
    registry = _registry(tmp_path / "bundle", extra_parameters=(ParameterSpec("minute_scope", ParameterType.JSON),))
    implementation = next(iter(registry.implementation_identities))
    external = ExternalArtifactStore(tmp_path / "external")
    parameters = {node.node_id: node.parameters for node in recipe.nodes}
    environment = ResearchRunEnvironment(plan_root=tmp_path, manifest={}, admitted_plans={"prices": admitted},
        database=None, source_databases={}, minute_data_root=tmp_path / "raw", holdout_ledger_anchor=tmp_path,
        node_parameters=parameters, semantics=None, fixed_clock=END, root_seed=0, workers=1,
        resource_timeout_seconds=None, strategy_spec_hashes={}, minute_scope_inputs={"market": scope},
        minute_scan_plans={"prices": scan})

    def context(name, inputs, outputs):
        work = tmp_path / name
        work.mkdir()
        node = NS(node_id=name, implementation_id=implementation, resource_budget=BUDGET, output_types=outputs)
        return RuntimeNodeContext(node, inputs, work, external, 0, END, BUDGET, None, None)

    scan_context = context("scan", {}, (("minute_1m", "data.minute-bars.1m.v1"),))
    scanned = minute_data.execute_data_minute_scan_v1(OperatorRuntimeContext(scan_context, environment)).values["minute_1m"]
    resample_context = context("resample", {"minute_1m": scanned}, (("bars", "data.minute-bars.v1"),))
    bars = minute_data.execute_research_bars_minute_resample_v1(OperatorRuntimeContext(resample_context, environment)).values["bars"]
    payload = json.loads((external.objects_root / bars.external_commit.semantic_hash / "result.json").read_text(encoding="utf-8"))
    assert "minute_scope_input" not in payload
    if wrong_scope:
        parameters["project"] = {"minute_scope": {**scope.reference, "name": "different"}}
    runner = ProjectNodeRunner(
        project_registry=registry, project_parameters_by_node={"project": parameters["project"]})
    project_context = context("project", {"bars": bars}, (("observations", "research.factor-observations.v1"),))
    if wrong_scope:
        with pytest.raises(ValueError, match="minute_scope"):
            runner.execute_project_node(node_context=project_context, run_id="run", attempt_id="attempt",
                node_execution_id="e" * 64, environment=environment)
        return
    outputs = runner.execute_project_node(node_context=project_context, run_id="run", attempt_id="attempt",
        node_execution_id="e" * 64, environment=environment)
    commit = outputs.values["observations"].external_commit
    paths = [external.objects_root / commit.semantic_hash / path for path in commit.files if path.endswith(".parquet")]
    assert len(paths) == 1
    assert pq.ParquetFile(paths[0]).read()["rows"].to_pylist() == [4]
    # 独立调用没有清理owner，仍提交正式结果并保留分区恢复材料。
    assert list((project_context.work_dir / "partitions").glob("*/attempt-*"))
    assert not (tmp_path / "artifact-lifecycle.json").exists()


@pytest.mark.parametrize("missing", [False, True])
def test_ordinary_project_consumer_scope_is_checked_by_formal_prepare(tmp_path, missing):
    from research_pipeline.extensions import ParameterSpec, ParameterType
    from research_pipeline.packages import compile_research_package, load_research_package
    from observation_package_support import copy_observation_package
    from test_project_operator_partitioned_input import _registry

    root = copy_observation_package(tmp_path / "package")
    scope = _scope(root)
    recipe = _ordinary_recipe(scope.reference)
    path = root / "spec/research.yaml"
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    spec.update(as_of=END, fixed_clock="2025-11-06T00:00:00+08:00")
    spec["requests"].append(dict(request_id="prices", dataset_id="cn_futures.minute_bar", dataset_version=2,
        field_ids=["code", "dt", "volume"], purpose="feature",
        time_range=dict(contract_version="instant-range-v2", start_at=START, end_at=END, timezone="Asia/Shanghai"),
        universe=dict(instruments=[CODE], snapshot_id=None), filters=[],
        sort=[dict(field_id="code", descending=False), dict(field_id="dt", descending=False)],
        budget=dict(max_rows=100, max_bytes=1_000_000, batch_size=2), adjustment="raw", limit=None))
    for node in recipe.nodes:
        params = node.parameters
        if node.node_id == "scan":
            params.update(scope_binding_hash=dict(scope.calendar.capability_binding)["minute_capability_manifest_hash"],
                          availability_policy_ref="available.minute.completed_bar.v1")
        if node.node_id == "resample":
            params.update(asset_class="cn_future", adjustment_mode="none",
                quality_policy_refs=["quality.minute.common_fields.v1", "quality.minute.futures.open_interest.v1"],
                availability_policy_ref="available.minute.completed_bar.v1")
        if node.node_id == "project" and missing:
            params.clear()
        spec["graph"]["nodes"].append(dict(node_id=node.node_id, operator_id=node.operator_id,
            operator_version="1.0.0", parameters=params, strategies=[], inputs=[dict(
                input_port=b.input_port, source_node_id=b.source_node_id,
                source_output_port="minute_1m" if b.source_node_id == "scan" else "bars") for b in node.inputs]))
    spec["result"]["tables"].append(dict(table_id="project", role="diagnostic", source_node_id="project",
        source_port="observations", artifact_type="research.factor-observations.v1",
        schema_id="fixture.factor-observation.v1", path_prefix="observations"))
    path.write_text(yaml.safe_dump(spec, allow_unicode=True, sort_keys=False), encoding="utf-8")
    registry = _registry(tmp_path / "bundle", extra_parameters=(ParameterSpec("minute_scope", ParameterType.JSON, required=False),))
    package = load_research_package(root)
    if missing:
        with pytest.raises(ValueError, match="项目消费者必须显式声明 minute_scope"):
            compile_research_package(package, admission=registry)
    else:
        plan = compile_research_package(package, admission=registry)
        assert any(node.node_id == "project" for node in plan.recipe.nodes)
