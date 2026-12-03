"""日线策略准入和LEAN准备的纯合同测试。"""
from datetime import date
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

from research_pipeline.data_plane.query_ir import DateRangeV1, QueryPurpose
from research_pipeline.domain.lean_algorithm import LeanAlgorithm, LeanAlgorithmLimits, LeanDataBinding, LeanStrategyDeclaration
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.project_strategy_admission import (
    daily_strategy_query, strategy_bars_frequency, validate_daily_strategy_plan,
)


def daily_query(**changes):
    values = dict(dataset_id="cn_equity.daily_bar", purpose=QueryPurpose.FEATURE, adjustment="raw",
                  time_range=DateRangeV1(date(2024, 1, 2), date(2024, 1, 5)),
                  field_ids=tuple("prices." + name for name in ("open", "high", "low", "close", "volume", "code", "date")),
                  universe=NS(instruments=("000001.XSHE",)))
    return NS(**(values | changes))


def daily_plan(**changes):
    query = daily_query()
    values = dict(query=query, columns=tuple((name, name.split(".")[-1]) for name in query.field_ids),
                  field_types=tuple((name, "date32" if name.endswith(".date") else "string" if name.endswith(".code") else "float64")
                                    for name in query.field_ids),
                  event_time_field="prices.date", instrument_field="prices.code",
                  daily_availability_policy_ref="available.daily.v1", daily_availability_rule="next_session_open",
                  minute_asset_class=None, session_close_binding=None,
                  temporal_selection=NS(source_timezone="Asia/Shanghai", visibility_filter=None))
    return NS(**(values | changes))


ALGORITHM = LeanAlgorithm(language="Python", entry_file="strategy.py", type_name="DailyStrategy")


def native_declaration(frequency="1d", asset_class="cn_stock"):
    columns = (daily_query().field_ids if frequency == "1d" else ("open", "high", "low", "close", "volume"))
    daily_time = (dict(rule="next_session_open", timezone="Asia/Shanghai",
        sessions=["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-08"])
        if frequency == "1d" and asset_class != "cn_future" else None)
    binding = LeanDataBinding(binding_id="ohlcv", input_port="bars", request_id="daily" if frequency == "1d" else "minute",
        kind="bars", resolution=frequency, columns=columns, daily_time=daily_time)
    return LeanStrategyDeclaration(strategy_id="daily", bundle_id="bundle", algorithm=ALGORITHM,
        limits=LeanAlgorithmLimits(initialize_seconds=30, time_step_seconds=30), input_bindings=(binding,),
        frequency=frequency, asset_class=asset_class).to_dict()


def open_plan():
    from research_pipeline.catalog import CompiledCatalog, PolicyContract, DriftAttestation
    from research_pipeline.data_plane import admit_query
    from research_pipeline.data_plane.query_ir import QueryIR, QueryBudget, UniverseSelection, SortKey
    from synthetic_catalog_fixture import load_synthetic_compiled_catalog
    catalog = load_synthetic_compiled_catalog()
    binding = next(item for item in catalog.bindings.values() if item["dataset_id"] == "cn_equity.session_open_state")
    policy = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(catalog.catalog_hash, binding["binding_id"], binding["source_profile"], binding["environment"],
        binding["expected_schema_revision"], binding["expected_schema_revision"], policy.content_hash, True)
    query = QueryIR("cn_equity.session_open_state", 2,
        tuple("fld_equity_open_state_" + name for name in ("date", "code", "open")), QueryPurpose.FEATURE,
        daily_query().time_range, UniverseSelection(("000001.XSHE",)), (),
        (SortKey("fld_equity_open_state_date"), SortKey("fld_equity_open_state_code")),
        QueryBudget(100, 100000), adjustment="unadjusted")
    return admit_query(query, catalog=catalog, binding=binding, attestation=attestation), catalog


def queries_for(query):
    opening, _ = open_plan()
    return {"daily": query, "open": opening.query}


def plans_for(plan):
    opening, _ = open_plan()
    return {"daily": plan, "open": opening}


@pytest.mark.parametrize("frequency,artifact", [("1m", "data.minute-bars.v1"), ("1d", "data.columnar-bundle.v1")])
def test_frequency_inferred_and_explicit(frequency, artifact):
    assert strategy_bars_frequency({}, {"bars": artifact}) == frequency
    assert strategy_bars_frequency({"frequency": frequency}, {"bars": artifact}) == frequency


@pytest.mark.parametrize("frequency,artifact", [("5m", "data.minute-bars.v1"), ("1d", "data.minute-bars.v1"), ("1m", "data.columnar-bundle.v1"), ("1d", "research.feature-set.v1")])
def test_frequency_rejects_other_intervals_and_port_conflicts(frequency, artifact):
    with pytest.raises(ResearchPackageError):
        strategy_bars_frequency({"frequency": frequency}, {"bars": artifact})


def graph():
    node = NS(parameters={"bars_request_id": "daily", "open_request_id": "open"}, inputs=(NS(input_port="bars", source_node_id="data", source_output_port="data"),
                 NS(input_port="snapshot", source_node_id="snapshot", source_output_port="snapshot")))
    nodes = {"snapshot": NS(node_id="snapshot", operator_id="data.minute.adjustment_snapshot",
                inputs=(NS(input_port="data", source_node_id="data", source_output_port="data"),), parameters={}),
             "data": NS(node_id="data", operator_id="data.columnar.materialize", inputs=(NS(input_port="admission", source_node_id="admit"),)),
             "admit": NS(operator_id="data.catalog.admission", inputs=(), parameters={"request_ids": ("daily", "factor", "open")})}
    return node, nodes


def test_daily_selects_one_request_from_shared_bundle():
    node, nodes = graph()
    query = daily_query()
    assert daily_strategy_query(node, nodes, {**queries_for(query), "factor": daily_query()}) is query


@pytest.mark.parametrize("request_id", [None, "absent", ["daily", "factor"]])
def test_daily_requires_unique_known_request(request_id):
    node, nodes = graph()
    node.parameters["bars_request_id"] = request_id
    with pytest.raises(ResearchPackageError):
        daily_strategy_query(node, nodes, queries_for(daily_query()))


@pytest.mark.parametrize("change", [dict(purpose=QueryPurpose.AUDIT), dict(adjustment="pre"), dict(adjustment="post"), dict(time_range=NS(start_at="minute"))])
def test_daily_rejects_invalid_query_semantics(change):
    node, nodes = graph()
    with pytest.raises(ResearchPackageError):
        daily_strategy_query(node, nodes, queries_for(daily_query(**change)))
    with pytest.raises(ResearchPackageError):
        validate_daily_strategy_plan(daily_plan(query=daily_query(**change)))


def test_daily_cannot_be_synthesized_from_minutes():
    node, nodes = graph()
    nodes["data"].operator_id = "research.bars.minute_resample"
    with pytest.raises(ResearchPackageError, match="直接绑定"):
        daily_strategy_query(node, nodes, queries_for(daily_query()))


def test_daily_mapping_uses_physical_names():
    projection = validate_daily_strategy_plan(daily_plan())
    assert projection["open"] == "prices.open"
    assert projection["date"] == "prices.date"


@pytest.mark.parametrize("change", [dict(columns=(("prices.close", "close"),)),
    dict(event_time_field="wrong"), dict(instrument_field="wrong"), dict(daily_availability_rule=None)])
def test_daily_rejects_missing_projection_or_visibility(change):
    with pytest.raises(ResearchPackageError):
        validate_daily_strategy_plan(daily_plan(**change))


def test_daily_scope_reuses_frozen_calendar_and_rules(monkeypatch):
    import research_pipeline.packages.minute_scope_admission as module
    import research_pipeline.platform.minute_reference as reference
    from research_pipeline.domain.minute_rule_snapshots import PROJECT_RULE_BUNDLE_VERSION
    from research_pipeline.domain.session_calendar import PROJECT_SESSION_BUNDLE_VERSION
    node, nodes = graph()
    node.node_id = "simulation"
    node.operator_id = "project.strategy"
    reference_payload = {"name": "market", "rules_hash": "rules"}
    node.parameters.update(strategy_declaration=native_declaration(), minute_scope=reference_payload, rule_bundle_hash="rules")
    for name, value in nodes.items():
        value.node_id = name
        if not hasattr(value, "parameters"):
            value.parameters = {}
    scope = NS(reference=reference_payload, rules=NS(bundle_hash="rules", contract_version=PROJECT_RULE_BUNDLE_VERSION,
        capability_binding=dict(consumer_id="c", minute_capability_manifest_hash="m", contract_version="v", binding_hash="b")),
        calendar=NS(contract_version=PROJECT_SESSION_BUNDLE_VERSION))
    monkeypatch.setattr(reference, "require_current_minute_capability_binding", lambda **kwargs: None)
    calls = []
    monkeypatch.setattr(module, "require_minute_request_coverage", lambda *args, **kwargs: calls.append((args, kwargs)))
    module.validate_minute_scope_graph(NS(nodes=(*nodes.values(), node)), queries_for(daily_query()), scope_inputs={"market": scope})
    assert calls[0][0] == (scope.rules, scope.calendar)
    assert calls[0][1]["start_at"].isoformat() == "2024-01-02T00:00:00+08:00"
    assert calls[0][1]["end_at"].isoformat() == "2024-01-06T00:00:00+08:00"


@pytest.mark.parametrize("declaration_frequency", ["1d", "1m"])
def test_prepare_checks_frequency_and_preserves_existing_daily_ports_and_parameters(tmp_path, monkeypatch, declaration_frequency):
    import research_pipeline.packages as packages
    import research_pipeline.platform.lean_runtime as runtime
    from research_pipeline.packages.store import PACKAGE_FILES
    path = Path(__file__).resolve().parents[1] / "integrations/lean/prepare.py"
    spec = importlib.util.spec_from_file_location("daily_prepare", path)
    prepare = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prepare)
    installation = tmp_path / "lean"
    parameters = dict(execution_backend="lean", lean_runtime={"installation_root": str(installation)},
        initial_cash_units=1000000, frequency="1d", bars_request_id="daily", open_request_id="open",
        execution_model="lean_next_session_open_v1", strategy_declaration=native_declaration(declaration_frequency))
    node = dict(operator_id="project.strategy", operator_version="1", parameters=parameters,
                inputs=[{"input_port": port} for port in ("bars", "snapshot", "signals")])
    source = tmp_path / "source"
    for name in PACKAGE_FILES:
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps({"graph": {"nodes": [node]}} if name == "spec/research.yaml" else {}), encoding="utf-8")
    sentinel = object()
    monkeypatch.setattr(packages, "load_research_package", lambda *args, **kwargs: sentinel)
    manifest = NS(bundle_hash="bundle", lean_algorithm=ALGORITHM, operator_spec=NS(resource_profile={"process_slots": 4},
        input_ports=(NS(port="bars", artifact_type="data.columnar-bundle.v1"),)))
    monkeypatch.setattr(prepare, "bundle_catalog", lambda root: {("project.strategy", "1"): (source, manifest)})
    monkeypatch.setattr(runtime, "validate_lean_runtime", lambda lock, **kwargs: lock)
    monkeypatch.setattr(runtime, "freeze_lean_runtime", lambda *args: pytest.fail("现有冻结安装不能重建"))
    if declaration_frequency == "1m":
        with pytest.raises(ValueError, match="执行频率与bars端口不一致"):
            prepare.prepare_package(source, tmp_path / "prepared", installation)
        assert not (tmp_path / "prepared").exists()
        return
    summary, loaded = prepare.prepare_package(source, tmp_path / "prepared", installation)
    assert loaded is sentinel
    assert summary["package"] == str(source.resolve())
    actual = prepare.read_mapping(source / "spec/research.yaml")["graph"]["nodes"][0]
    assert actual["parameters"] == parameters
    assert actual["inputs"] == node["inputs"]


def strategy_recipe(monkeypatch):
    import research_pipeline.platform.lean_runtime as runtime
    from research_pipeline.domain.trading import InstrumentKey
    from research_pipeline.packages.project_strategy_admission import validate_project_strategy_recipe
    node, nodes = graph()
    node.node_id, node.operator_id, node.operator_version = "simulation", "project.strategy", "1"
    node.parameters.update(execution_backend="lean", execution_mode="strategy",
        execution_model="lean_next_session_open_v1", claim_ceiling="bar_level_research_only", price_scale=2,
        minute_scope={"name": "market"}, slippage_bps=0, slippage_ticks=0,
        instruments=[InstrumentKey("000001.XSHE", "cn_stock", "XSHE", "CNY", "stock").to_dict()],
        strategy_declaration=native_declaration())
    for key, value in nodes.items():
        value.node_id = key
        if not hasattr(value, "parameters"):
            value.parameters = {}
    token = NS(manifest=NS(bundle_hash="bundle", lean_algorithm=ALGORITHM, operator_spec=NS(resource_profile={"process_slots": 4},
        input_ports=(NS(port="bars", artifact_type="data.columnar-bundle.v1"),
                     NS(port="snapshot", artifact_type="data.adjustment-factor-snapshot.v1")),
        output_ports=(NS(port="simulation", artifact_type="research.lean-simulation.v4"),))))
    admission = NS(project_token=lambda *args: token)
    monkeypatch.setattr(runtime, "validate_lean_runtime", lambda *args, **kwargs: None)
    recipe = NS(nodes=(*nodes.values(), node))
    plan = daily_plan()
    return validate_project_strategy_recipe, recipe, admission, node, plan


def test_full_daily_recipe_accepts_ohlcv_history_without_frequency(monkeypatch):
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    validate(recipe, admission, queries_for(plan.query), query_plans=plans_for(plan), catalog=open_plan()[1])


@pytest.mark.parametrize("model,claim", [("lean_next_completed_close_v1", "bar_level_research_only"),
                                        ("lean_next_session_open_v1", "tradable_simulation")])
def test_full_daily_recipe_rejects_wrong_model_or_claim(monkeypatch, model, claim):
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    node.parameters.update(execution_model=model, claim_ceiling=claim)
    with pytest.raises(ResearchPackageError, match="执行模型"):
        validate(recipe, admission, queries_for(plan.query), query_plans=plans_for(plan), catalog=open_plan()[1])


def test_full_daily_recipe_requires_admitted_plan(monkeypatch):
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    with pytest.raises(ResearchPackageError, match="正式准入计划"):
        validate(recipe, admission, queries_for(plan.query), query_plans={})


@pytest.mark.parametrize("frequency,artifact,model,asset_class", [
    ("1d", "data.columnar-bundle.v1", "lean_next_session_open_v1", "cn_stock"),
    ("1m", "data.minute-bars.v1", "lean_next_completed_close_v1", "cn_stock"),
    ("1d", "data.columnar-bundle.v1", "lean_next_session_open_v1", "cn_future"),
    ("1m", "data.minute-bars.v1", "lean_next_completed_close_v1", "cn_future"),
])
def test_prepare_conversion_freezes_frequency_model_and_preserves_ports(tmp_path, monkeypatch, frequency, artifact, model, asset_class):
    import research_pipeline.packages as packages
    import research_pipeline.extensions as extensions
    import research_pipeline.platform.lean_runtime as runtime
    import research_pipeline.runtime.operator_registry as registry
    from research_pipeline.packages.models import ResearchPackage
    from research_pipeline.packages.store import PACKAGE_FILES
    path = Path(__file__).resolve().parents[1] / "integrations/lean/prepare.py"
    module_spec = importlib.util.spec_from_file_location("daily_convert", path)
    prepare = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(prepare)
    parameters = dict(initial_cash_units=1000000, frequency=frequency, bars_request_id="daily", open_request_id="open",
        execution_model=model, strategy_declaration=native_declaration(frequency, asset_class))
    input_names = ("bars",) if asset_class == "cn_future" else ("bars", "snapshot")
    node = dict(node_id="simulation", operator_id="project.strategy", operator_version="1", parameters=parameters,
        inputs=[dict(input_port=port, source_node_id=port, source_output_port=port) for port in input_names])
    source_tables = [dict(table_id="source_daily", role="primary", source_node_id="simulation",
        source_port="simulation", artifact_type="research.lean-simulation.v4", schema_id="research.lean.daily.v4",
        path_prefix="lean/daily")] if asset_class == "cn_future" else []
    source_node = dict(node_id="bars", operator_id="data.columnar.materialize", operator_version="1.0.0")
    research = dict(graph={"nodes": [node, source_node]}, requests=[{"request_id": "daily"}],
        result={"contract_version": "research-result-spec-v1", "tables": source_tables})
    metadata = dict(metric_contract=dict(contract_id="m", version="1", metrics=[], semantics={}))
    source = tmp_path / "source"
    for name in PACKAGE_FILES:
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(research if name == "spec/research.yaml" else metadata if name == "package.yaml" else {}), encoding="utf-8")
    ports = (extensions.PortSpec("bars", artifact),)
    if asset_class != "cn_future":
        ports += (extensions.PortSpec("snapshot", "data.adjustment-factor-snapshot.v1"),)
    operator_spec = NS(resource_profile={"process_slots": 4}, input_ports=ports, output_ports=(),
        parameters=(extensions.ParameterSpec("execution_model", extensions.ParameterType.STRING, allowed_values=(model,)),),
        operator_id="project.strategy", operator_version="1", strategy_roles=(), determinism_mode="deterministic",
        seed_policy="none", code_hash="code", pit_capabilities=())
    manifest = NS(bundle_hash="bundle", lean_algorithm=ALGORITHM, operator_spec=operator_spec)
    monkeypatch.setattr(prepare, "bundle_catalog", lambda root: {("project.strategy", "1"): (source, manifest)})
    frozen = {"installation_root": str(tmp_path / "lean"), "identity": "frozen"}
    monkeypatch.setattr(runtime, "validate_lean_runtime", lambda lock, **kwargs: lock)
    monkeypatch.setattr(runtime, "freeze_lean_runtime", lambda root: frozen)
    monkeypatch.setattr(registry, "build_mainline_operator_registry", lambda: NS(operator_specs=()))
    captured = {}
    monkeypatch.setattr(extensions.OperatorSpec, "build", lambda **kwargs: captured.update(kwargs) or NS(**kwargs))
    monkeypatch.setattr(prepare, "rebuild_bundle", lambda *args, **kwargs: tmp_path / "new-bundle")
    package = NS(package_slug="daily", display_name="日线", package_version="1", builder_id="builder",
        sources=(), localizations=(), claim_contract=None, minute_scope_inputs={})
    monkeypatch.setattr(packages, "load_research_package", lambda *args, **kwargs: package)
    monkeypatch.setattr(ResearchPackage, "build", lambda **kwargs: NS(**kwargs))
    summary, converted = prepare.prepare_package(source, tmp_path / "converted", tmp_path / "lean")
    actual = converted.spec_payload["graph"]["nodes"][0]
    assert actual["parameters"]["frequency"] == frequency
    assert actual["parameters"]["bars_request_id"] == "daily"
    assert actual["parameters"]["open_request_id"] == "open"
    assert actual["parameters"]["execution_model"] == model
    assert actual["parameters"]["strategy_declaration"]["frequency"] == frequency
    assert actual["parameters"]["lean_runtime"] == frozen
    assert actual["inputs"] == node["inputs"]
    assert captured["input_ports"] == ports
    names = [item.name for item in captured["parameters"]]
    assert names.count("execution_backend") == names.count("lean_runtime") == 1
    assert next(item for item in captured["parameters"] if item.name == "execution_model").allowed_values == (model,)
    assert converted.spec_payload["requests"] == [{"request_id": "daily", "filters": [], "limit": None}]
    assert converted.spec_payload["graph"]["nodes"][1] == {**source_node, "inputs": [], "parameters": {}, "strategies": []}
    written = prepare.read_mapping(Path(summary["package"]) / "spec/research.yaml")
    assert written["requests"] == research["requests"]
    from research_pipeline.results import ResultSpec, ResultTableSpec
    result_spec = ResultSpec.build(tuple(ResultTableSpec.from_dict(table)
        for table in converted.spec_payload["result"]["tables"]))
    assert len(result_spec.tables) == 9
    primary = [table for table in result_spec.tables if table.role == "primary"]
    assert [table.table_id for table in primary] == ["lean_daily"]
    assert all(table.table_id != "source_daily" for table in result_spec.tables)
    assert len(converted.metric_contract.metrics) == (15 if asset_class == "cn_future" else 14)


def test_daily_formal_admission_checks_physical_plan(monkeypatch):
    from research_pipeline.packages.project_strategy_admission import validate_daily_strategy_plans
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    validate(recipe, admission, queries_for(plan.query))
    validate_daily_strategy_plans(recipe, plans_for(plan), catalog=open_plan()[1])
    with pytest.raises(ResearchPackageError):
        validate_daily_strategy_plans(recipe, {})
    plan.columns = (("prices.close", "close"),)
    with pytest.raises(ResearchPackageError):
        validate_daily_strategy_plans(recipe, plans_for(plan), catalog=open_plan()[1])


def test_daily_admitted_mapping_reads_real_duckdb_with_bounded_query(tmp_path):
    """真实SQL编译使用逻辑列，物理证券、日期和OHLCV保持正确对应。"""
    from dataclasses import replace
    import duckdb
    from research_pipeline.data_plane.query_ir import QueryIR, QueryBudget, UniverseSelection, SortKey
    from research_pipeline.data_plane.temporal import TemporalSelectionPlan, SelectionClock
    from research_pipeline.data_plane.providers.sql import compile_duckdb_query
    from test_project_causal_admission import _admitted

    columns = tuple(("prices." + name, name) for name in ("open", "high", "low", "close", "volume", "code", "date"))
    fields = tuple(logical for logical, _ in columns)
    types = tuple((logical, "string" if physical == "code" else "date32" if physical == "date" else "float64")
                  for logical, physical in columns)
    query = QueryIR("fixture.daily", 1, fields, QueryPurpose.FEATURE,
        DateRangeV1(date(2024, 1, 2), date(2024, 1, 5)), UniverseSelection(("000001.XSHE",)), (),
        (SortKey("prices.date"), SortKey("prices.code")), QueryBudget(100, 100000),
        adjustment="raw", as_of="2024-01-05")
    temporal = TemporalSelectionPlan(SelectionClock("query_as_of"), "prices.date", fields, fields, types)
    plan = replace(_admitted(), query=query, columns=columns, field_types=types,
        field_nullables=tuple((field, False) for field in fields), primary_key=("prices.code", "prices.date"),
        event_time_field="prices.date", instrument_field="prices.code", temporal_selection=temporal,
        daily_availability_policy_ref="available.daily.v1", daily_availability_rule="next_session_open")
    mapping = validate_daily_strategy_plan(plan)
    database = tmp_path / "daily-admission.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute('CREATE TABLE prices (code VARCHAR, date DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE)')
        connection.executemany('INSERT INTO prices (code, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)', [
            ("000001.XSHE", "2024-01-05", 11., 13., 10., 12., 200.),
            ("000001.XSHE", "2024-01-02", 10., 12., 9., 11., 100.),
            ("000001.XSHE", "2024-01-08", 99., 100., 98., 99., 999.),
            ("000002.XSHE", "2024-01-02", 88., 90., 87., 89., 888.),
        ])
    sql, parameters = compile_duckdb_query(plan)
    with duckdb.connect(str(database), read_only=True) as connection:
        table = connection.execute(sql, parameters).to_arrow_table()
    assert table.column_names == list(fields)
    assert table[mapping["date"]].to_pylist() == [date(2024, 1, 2), date(2024, 1, 5)]
    assert table[mapping["code"]].to_pylist() == ["000001.XSHE", "000001.XSHE"]
    assert table[mapping["open"]].to_pylist() == [10., 11.]
    assert table[mapping["close"]].to_pylist() == [11., 12.]
    assert table[mapping["volume"]].to_pylist() == [100., 200.]
    with pytest.raises(ResearchPackageError, match="证券、交易日"):
        validate_daily_strategy_plan(replace(plan, instrument_field="prices.close"))


@pytest.mark.parametrize("frequency", ["1m", "1d"])
def test_strategy_declaration_round_trip_supports_only_approved_frequencies(monkeypatch, frequency):
    from research_pipeline.domain.strategy_declaration import parse_strategy_declaration
    raw = native_declaration(frequency)
    declaration = parse_strategy_declaration(raw)
    assert declaration.frequency == frequency
    assert parse_strategy_declaration(declaration.to_dict()) == declaration


@pytest.mark.parametrize("frequency", ["5m", "60m", "daily", "1w"])
def test_strategy_declaration_rejects_other_frequencies(monkeypatch, frequency):
    from research_pipeline.domain.strategy_declaration import parse_strategy_declaration
    from research_pipeline.platform.errors import StrategyProtocolError
    _, _, _, node, _ = strategy_recipe(monkeypatch)
    raw = node.parameters["strategy_declaration"]
    raw["frequency"] = frequency
    with pytest.raises(StrategyProtocolError, match="1m或1d"):
        parse_strategy_declaration(raw)


@pytest.mark.parametrize("node_frequency", [None, "1d"])
def test_admission_rejects_declaration_frequency_mismatch(monkeypatch, node_frequency):
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    if node_frequency is not None:
        node.parameters["frequency"] = node_frequency
    node.parameters["strategy_declaration"] = native_declaration("1m")
    with pytest.raises(ResearchPackageError, match="执行频率与bars端口不一致"):
        validate(recipe, admission, queries_for(plan.query), query_plans=plans_for(plan), catalog=open_plan()[1])


def test_formal_plan_publication_rejects_incomplete_daily_projection(tmp_path, monkeypatch):
    from research_pipeline.application import research_plan_store as store
    from research_pipeline.platform.canonical import typed_canonical_hash
    node, nodes = graph()
    node.parameters["strategy_declaration"] = {}
    node.node_id = "simulation"
    node.operator_id = "project.daily_strategy"
    for key, value in nodes.items():
        value.node_id = key
        if not hasattr(value, "parameters"):
            value.parameters = {}
    recipe = NS(nodes=(*nodes.values(), node))
    query_plan = daily_plan(columns=(("prices.close", "close"),))
    query_plan.query.to_dict = lambda: {"fixture": "daily"}
    package_hash = "a" * 64
    graph_plan = NS(recipe=recipe, package_hash=package_hash, plan_hash="b" * 64,
                    request_ids=("daily", "open"), queries=(query_plan.query, open_plan()[0].query))
    contract = {"value": "fixture"}
    contract_hash = typed_canonical_hash(contract)
    contract["contract_hash"] = contract_hash
    monkeypatch.setattr(store, "_validate_research_identity", lambda *args, **kwargs: {
        "metric_contract_hash": contract_hash, "claim_contract_hash": contract_hash})
    monkeypatch.setattr(store, "validate_project_causal_admitted_sources", lambda *args, **kwargs: None)
    destination = tmp_path / "formal-plan"
    with pytest.raises(ResearchPackageError, match="OHLCV"):
        store.publish_operator_graph_research_plan(destination,
            package_id=f"research_package_{package_hash[:16]}", plan=graph_plan,
            research_identity={}, metric_contract=contract, claim_contract=contract,
            admitted_plans={"daily": query_plan, "open": open_plan()[0]}, execution_estimates={}, dag=None)
    assert not destination.exists()
    assert not destination.with_name(".formal-plan.tmp").exists()


@pytest.mark.parametrize("multiple", [False, True])
def test_daily_snapshot_producer_binds_bundle_without_bars_parquet(tmp_path, monkeypatch, multiple):
    from research_pipeline.runtime.adapters import minute_adjustment as adapter
    from research_pipeline.runtime.adapters.minute_strategy_pit import strategy_snapshot_context
    from test_strategy_snapshot_input import member
    from research_pipeline.runtime.lean.market_io import DailyMarketSource
    import research_pipeline.runtime.lean.market_io as source_module
    import pyarrow as pa
    source_hash = "c" * 64
    daily = daily_plan()
    daily.to_dict = lambda: {}
    reference = NS(contract_version="direct-dataset-ref-v1")
    from research_pipeline.runtime.lean import native_data as lean_native_data
    monkeypatch.setattr(lean_native_data.DatasetArtifactRef, "from_dict", lambda raw: reference)
    monkeypatch.setattr(lean_native_data, "_resolve_dataset", lambda *args: NS(iter_batches=lambda **kwargs: iter(())))
    (tmp_path / "data").mkdir()
    monkeypatch.setattr(source_module, "_input_external_root", lambda *args: tmp_path)
    monkeypatch.setattr(source_module, "_cash_sessions", lambda *args: ({}, {
        "2024-01-02": dict(start_at="2024-01-02T09:30:00+08:00", end_at="2024-01-02T15:00:00+08:00",
            session_open_at="2024-01-02T09:30:00+08:00", session_close_at="2024-01-02T15:00:00+08:00")}))
    monkeypatch.setattr(source_module, "_environment", lambda context: NS(admitted_plans={"daily": daily, "open": open_plan()[0]}))
    bundle = {"bundle_hash": source_hash, "references": {"daily": {}, "open": {}}}
    context = NS(effective_resource_budget=NS(memory_bytes=1024 * 1024))
    market = DailyMarketSource(context, {"data_bundle": bundle}, NS(), ["000001.XSHE"], "daily", "open")
    monkeypatch.setattr(adapter, "_input_data_bundle", lambda context: bundle)
    parameters = dict(instrument_id="000001.XSHE")
    monkeypatch.setattr(adapter, "_parameters", lambda context: parameters)
    monkeypatch.setattr(adapter, "_build_minute_adjustment_snapshot_payload", lambda *args, **kwargs: member())
    monkeypatch.setattr(adapter, "_adjustment_snapshot_parquet_row", lambda payload: {"fixture": "snapshot"})
    captured = {}
    def external(context, payload, **kwargs):
        captured.update(kwargs)
        return payload
    monkeypatch.setattr(adapter, "_external_result", external)
    if multiple:
        parameters.clear()
        parameters.update(instrument_ids=["000001.XSHE"], asset_class="cn_stock",
            as_of="2024-01-05T15:01:00+08:00", applicable_start="2024-01-02T09:30:00+08:00",
            applicable_end="2024-01-05T15:00:00+08:00", factor_request_id="factor", corporate_action_request_id="action")
        table = pa.Table.from_pylist([{"fld_equity_daily_date": date(2023, 12, 29),
            "fld_equity_daily_code": "000001.XSHE", "fld_equity_daily_close": 10., "fld_equity_daily_factor": 1.}])
        monkeypatch.setattr(adapter, "_columnar_request_dataset", lambda *args: (
            NS(iter_batches=lambda **kwargs: iter(table.to_batches())), reference, None))
        monkeypatch.setattr(adapter, "_temporal_corporate_action_rows_many", lambda *args, **kwargs: ({"000001.XSHE": ()}, reference))
    payload = adapter.execute_data_minute_adjustment_snapshot_v1(context)
    assert payload["source_data_bundle_hash"] == market.source_identity == source_hash
    result = strategy_snapshot_context(payload, source_bars_hash=market.source_identity, frequency="1d")
    assert result["source_bars_snapshot_hash"] == source_hash
    assert set(captured["parquet_rows"]) == {"snapshot"}
    assert not list(tmp_path.rglob("*.parquet"))
    with pytest.raises(ValueError, match="来源身份"):
        strategy_snapshot_context(payload, source_bars_hash="d" * 64, frequency="1d")
    payload.pop("source_data_bundle_hash")
    with pytest.raises(ValueError, match="来源身份"):
        strategy_snapshot_context(payload, source_bars_hash=source_hash, frequency="1d")


def test_daily_snapshot_must_share_actual_bars_bundle():
    node, nodes = graph()
    nodes["snapshot"].inputs[0].source_node_id = "other-materialize"
    with pytest.raises(ResearchPackageError, match="同一列式"):
        daily_strategy_query(node, nodes, queries_for(daily_query()))


@pytest.mark.parametrize("request_id", [None, "absent", "daily", ["open"]])
def test_daily_requires_explicit_independent_open_request(request_id):
    node, nodes = graph()
    node.parameters["open_request_id"] = request_id
    with pytest.raises(ResearchPackageError, match="open_request_id"):
        daily_strategy_query(node, nodes, queries_for(daily_query()))


@pytest.mark.parametrize("change", [
    dict(adjustment="pre"), dict(purpose=QueryPurpose.AUDIT),
    dict(time_range=DateRangeV1(date(2024, 1, 3), date(2024, 1, 5))),
    dict(universe=NS(instruments=("600000.XSHG",))),
])
def test_open_request_rejects_different_scope_or_semantics(change):
    node, nodes = graph()
    queries = queries_for(daily_query())
    original = queries["open"]
    queries["open"] = NS(**{**vars(original), **change})
    with pytest.raises(ResearchPackageError, match="同证券、同日期"):
        daily_strategy_query(node, nodes, queries)


def test_open_admission_requires_same_bundle():
    node, nodes = graph()
    nodes["admit"].parameters["request_ids"] = ("daily", "factor")
    with pytest.raises(ResearchPackageError, match="open_request_id"):
        daily_strategy_query(node, nodes, queries_for(daily_query()))


@pytest.mark.parametrize("mutation", ["projection", "instrument", "event", "visibility", "clock", "catalog"])
def test_open_plan_rejects_incorrect_mapping_or_session_open_rule(mutation):
    from dataclasses import replace
    from research_pipeline.packages.project_strategy_admission import validate_daily_open_plan
    opening, catalog = open_plan()
    bars = daily_plan()
    if mutation == "projection":
        opening = replace(opening, columns=tuple(item for item in opening.columns if item[1] != "open"))
    elif mutation == "instrument":
        opening = replace(opening, instrument_field="fld_equity_open_state_open")
    elif mutation == "event":
        # 构造器本身拒绝事件列与时态计划不一致；保留真实计划其他事实。
        opening = NS(**{**vars(opening), "event_time_field": "fld_equity_open_state_open"})
    elif mutation == "visibility":
        opening = replace(opening, temporal_selection=replace(opening.temporal_selection, visibility_filter=None))
    elif mutation == "clock":
        opening = replace(opening, availability_policy_hash="0" * 64)
    else:
        catalog = None
    with pytest.raises(ResearchPackageError):
        validate_daily_open_plan(opening, bars, catalog=catalog)


def test_catalog_daily_high_low_and_open_keep_separate_visibility():
    from research_pipeline.catalog import CompiledCatalog
    from synthetic_catalog_fixture import load_synthetic_compiled_catalog
    catalog = load_synthetic_compiled_catalog()
    daily = catalog.datasets["cn_equity.daily_bar"]
    opening = catalog.datasets["cn_equity.session_open_state"]
    assert {"fld_equity_daily_high", "fld_equity_daily_low"} <= set(daily["fields"])
    assert catalog.policies[daily["available_time_policy"]]["rules"]["available_after"] == "next_session_open"
    assert catalog.policies[opening["available_time_policy"]]["rules"]["available_after"] == "session_open"
    assert "fld_equity_open_state_open" in opening["fields"]
    assert not {"fld_equity_daily_high", "fld_equity_daily_low", "fld_equity_daily_close", "fld_equity_daily_volume"} & set(opening["fields"])


@pytest.mark.parametrize("price_scale", [None, 3, True, 2.0])
def test_stock_admission_requires_price_scale_two(monkeypatch, price_scale):
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    node.parameters["price_scale"] = price_scale
    with pytest.raises(ResearchPackageError, match="price_scale"):
        validate(recipe, admission, queries_for(plan.query))


def test_omitted_stock_price_scale_uses_the_runtime_default(monkeypatch):
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    node.parameters.pop("price_scale")
    validate(recipe, admission, queries_for(plan.query))


def test_declaration_asset_class_must_match_instruments(monkeypatch):
    from research_pipeline.domain import InstrumentKey
    validate, recipe, admission, node, plan = strategy_recipe(monkeypatch)
    node.parameters["instruments"] = [InstrumentKey("000001.XSHE", "cn_etf", "XSHE", "CNY", "etf").to_dict()]
    with pytest.raises(ResearchPackageError, match="同资产类别"):
        validate(recipe, admission, queries_for(plan.query))


def test_custom_etf_catalog_daily_and_open_sources_are_admitted(tmp_path):
    from copy import deepcopy
    import duckdb
    import yaml
    from research_pipeline.catalog import CompiledCatalog, compile_catalog, CatalogPreflight
    from research_pipeline.catalog.discovery import DuckDBSourceInspector
    from research_pipeline.catalog.declarative import load_declarative_catalog
    from research_pipeline.data_plane import admit_query
    from research_pipeline.data_plane.query_ir import QueryIR, QueryBudget, SortKey, UniverseSelection
    from research_pipeline.packages.project_strategy_admission import validate_daily_strategy_plans
    from synthetic_catalog_fixture import FIXTURE_YAML
    root = FIXTURE_YAML
    original = yaml.safe_load(root.read_text(encoding="utf-8"))
    selected = [deepcopy(item) for item in original["datasets"] if item["dataset_id"] in {
        "cn_equity.daily_bar", "cn_equity.session_open_state"}]
    for index, dataset in enumerate(selected):
        dataset.update(dataset_id=("synthetic.etf.completed", "synthetic.etf.opening")[index],
            market="cn_etf", instrument_type="etf", source_profile="synthetic_etf", environment="test",
            expected_schema_revision="fixture", dataset_version=1, binding_version=1)
    database = tmp_path / "etf.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute('CREATE TABLE daily_price_unadjusted (code VARCHAR, date DATE, open DOUBLE, close DOUBLE, low DOUBLE, high DOUBLE, volume DOUBLE, money DOUBLE, factor DOUBLE, high_limit DOUBLE, low_limit DOUBLE, avg DOUBLE, pre_close DOUBLE, paused TINYINT)')
    with DuckDBSourceInspector(database, source_profile="synthetic_etf", environment="test") as inspector:
        revision = inspector.observe_current_schema("daily_price_unadjusted").schema_revision
    for dataset in selected:
        dataset["expected_schema_revision"] = revision
    policy_ids = {"available.daily.v1", "available.equity.session-open.v1", "revision.none.v1", "drift.strict.v1"}
    definition = dict(bundle_version="catalog-bundle-v1",
        coverage_slots=[dict(slot_id="daily", decision="approved", target_ids=[item["dataset_id"] for item in selected])],
        policies=[item for item in original["policies"] if item["policy_id"] in policy_ids], datasets=selected)
    source = tmp_path / "catalog.yaml"
    source.write_text(yaml.safe_dump(definition, allow_unicode=True), encoding="utf-8")
    declaration = load_declarative_catalog((source,), allow_generated_approvals=True)
    catalog = compile_catalog(baseline=declaration.baseline, expected_baseline_hash=declaration.baseline.content_hash,
        manifest=declaration.manifest, contracts=declaration.contracts, decisions=declaration.decisions, release_root=tmp_path / "catalog")
    plans = {}
    for request_id, dataset in zip(("daily", "open"), selected):
        prefix = "fld_equity_daily_" if request_id == "daily" else "fld_equity_open_state_"
        fields = ("date", "code", "open", "high", "low", "close", "volume") if request_id == "daily" else ("date", "code", "open")
        query = QueryIR(dataset["dataset_id"], 1, tuple(prefix + name for name in fields), QueryPurpose.FEATURE,
            daily_query().time_range, UniverseSelection(("510300.XSHG",)), (),
            (SortKey(prefix + "date"), SortKey(prefix + "code")), QueryBudget(100, 100000), adjustment="unadjusted")
        with DuckDBSourceInspector(database, source_profile="synthetic_etf", environment="test") as inspector:
            binding, attestation = CatalogPreflight(catalog).resolve_current_binding(inspector=inspector,
                dataset_id=dataset["dataset_id"], dataset_version=1, source_profile="synthetic_etf", environment="test", binding_version=1)
        plans[request_id] = admit_query(query, catalog=catalog, binding=binding, attestation=attestation)
    node, nodes = graph()
    for key, value in nodes.items():
        value.node_id = key
        if not hasattr(value, "parameters"):
            value.parameters = {}
    node.node_id = "strategy"
    node.parameters["strategy_declaration"] = {"asset_class": "cn_etf"}
    recipe = NS(nodes=(*nodes.values(), node))
    validate_daily_strategy_plans(recipe, plans, catalog=catalog)
    node.parameters["strategy_declaration"]["asset_class"] = "cn_stock"
    with pytest.raises(ResearchPackageError, match="Catalog资产类型"):
        validate_daily_strategy_plans(recipe, plans, catalog=catalog)


@pytest.mark.parametrize("price_scale,accepted", [(3, True), (2, False), (3.0, False)])
def test_etf_declaration_and_price_scale_match_asset(monkeypatch, price_scale, accepted):
    from dataclasses import replace
    from research_pipeline.domain import InstrumentKey
    from research_pipeline.data_plane.query_ir import UniverseSelection
    validate, recipe, admission, node, _ = strategy_recipe(monkeypatch)
    code = "510300.XSHG"
    node.parameters["strategy_declaration"]["asset_class"] = "cn_etf"
    node.parameters["instruments"] = [InstrumentKey(code, "cn_etf", "XSHG", "CNY", "etf").to_dict()]
    node.parameters["price_scale"] = price_scale
    query = daily_query(universe=NS(instruments=(code,)))
    opening, _ = open_plan()
    queries = {"daily": query, "open": replace(opening.query, universe=UniverseSelection((code,)))}
    if accepted:
        validate(recipe, admission, queries)
    else:
        with pytest.raises(ResearchPackageError, match="price_scale"):
            validate(recipe, admission, queries)
