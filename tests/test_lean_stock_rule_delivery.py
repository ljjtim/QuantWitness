"""现货日内规则交接及OHLCV准入合同，全部使用内存数据。"""
from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from research_pipeline.domain import InstrumentKey, load_session_policy_bundle
from research_pipeline.domain.lean_algorithm import LeanAlgorithm, LeanAlgorithmLimits, LeanDataBinding, LeanStrategyDeclaration
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.runtime.lean import inputs as adapter
from minute_rule_fixture import _bundle, _rebundle
from tests.test_lean_daily_admission import graph, daily_plan, open_plan


DAY = date(2024, 1, 2)
TZ = ZoneInfo("Asia/Shanghai")


def stamp(clock):
    return datetime.fromisoformat(f"2024-01-02T{clock}:00+08:00")


def revised_rules(asset="cn_stock"):
    payload = _bundle(asset).to_dict()
    prefix = "cn_fund" if asset == "cn_etf" else "cn_stock"
    code = "510300.XSHG" if asset == "cn_etf" else "000001.XSHE"
    base = {row["rule_id"].split(".")[-2]: row for row in payload["rules"]
            if row["instrument_id"] == code}
    for kind, revision, clock, changes in (
            ("suspension", 2, "10:00", {"paused": True}),
            ("trading_fee", 2, "10:30", {"commission_ppm": 700}),
            ("suspension", 3, "11:00", {"paused": False})):
        original = base[kind]
        payload["rules"].append({**original, "revision": revision,
            "available_at": stamp(clock).isoformat(),
            "parameters": {**original["parameters"], **changes}})
    # 今天已可见但明天才生效的规则不能变成今天的切换点。
    original = base["lot_size"]
    payload["rules"].append({**original, "revision": 2, "effective_from": "2024-01-03",
        "effective_to": "2024-01-03", "available_at": stamp("10:15").isoformat()})
    return _rebundle(payload), code, prefix


def test_frozen_rule_files_preserve_intraday_revisions(tmp_path, monkeypatch):
    from tests.test_lean_strategy_inputs import frozen_scope, setup, prepared

    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)
    rules, code, prefix = revised_rules()
    scope = frozen_scope(tmp_path / "revised", rules)
    parameters["minute_scope"] = scope.reference
    monkeypatch.setattr(adapter, "_minute_scope_from_payload", lambda *args: scope)
    with prepared(context, parameters, declared, bundle, root) as result:
        assert "_day_stream" not in result
        files = adapter.frozen_rule_files(scope)
        ids = [f"rule.{prefix}.suspension.v1", f"rule.{prefix}.trading_fee.v1"]
        rows = adapter._frozen_rule_rows(files, rule_ids=ids, action_dates={code: [DAY.isoformat()]})
        assert [(row["revision"], row["parameters"]["paused"]) for row in rows
                if row["rule_id"] == ids[0]] == [(1, False), (2, True), (3, False)]
        assert [(row["revision"], row["parameters"]["commission_ppm"]) for row in rows
                if row["rule_id"] == ids[1]][-1] == (2, 700)


def validate_native_quotes(monkeypatch, columns, frequency, asset):
    import research_pipeline.platform.lean_runtime as runtime
    from research_pipeline.packages.project_strategy_admission import validate_project_strategy_recipe

    algorithm = LeanAlgorithm(language="Python", entry_file="strategy.py", type_name="ResearchAlgorithm")
    binding = LeanDataBinding(binding_id="ohlcv", input_port="bars", request_id="daily",
        kind="bars", resolution=frequency, columns=columns)
    declaration = LeanStrategyDeclaration(strategy_id="test", bundle_id="bundle", algorithm=algorithm,
        asset_class=asset, frequency=frequency, input_bindings=(binding,),
        limits=LeanAlgorithmLimits(initialize_seconds=60, time_step_seconds=60))
    code, exchange = ("510300.XSHG", "XSHG") if asset == "cn_etf" else ("000001.XSHE", "XSHE")
    instrument = InstrumentKey(code, asset, exchange, "CNY", "etf" if asset == "cn_etf" else "stock")
    node, nodes = graph()
    node.node_id, node.operator_id, node.operator_version = "simulation", "project.strategy", "1"
    node.parameters.update(execution_backend="lean", execution_mode="strategy",
        execution_model="lean_next_session_open_v1" if frequency == "1d" else "lean_next_completed_close_v1",
        claim_ceiling="bar_level_research_only", minute_scope={"name": "market"},
        slippage_bps=0, slippage_ticks=0, instruments=[instrument.to_dict()],
        strategy_declaration=declaration.to_dict())
    nodes["admit"].node_id = "admit"
    nodes["admit"].inputs = ()
    nodes["data"].parameters = {}
    if frequency == "1m":
        nodes["data"].operator_id = "data.minute.scan"
        nodes["data"].parameters["request_ids"] = ["daily"]
    bar_type = "data.columnar-bundle.v1" if frequency == "1d" else "data.minute-bars.v1"
    ports = (SimpleNamespace(port="bars", artifact_type=bar_type),
             SimpleNamespace(port="snapshot", artifact_type="data.adjustment-factor-snapshot.v1"))
    spec = SimpleNamespace(resource_profile={"process_slots": 4}, input_ports=ports,
        output_ports=(SimpleNamespace(port="simulation", artifact_type="research.lean-simulation.v4"),))
    manifest = SimpleNamespace(bundle_hash=declaration.bundle_id, lean_algorithm=algorithm, operator_spec=spec)
    admission = SimpleNamespace(project_token=lambda *args: SimpleNamespace(manifest=manifest))
    monkeypatch.setattr(runtime, "validate_lean_runtime", lambda *args, **kwargs: None)
    fields = ("open", "high", "low", "close", "volume", "code", "date")
    plan = daily_plan(field_types={}, session_close_binding=None, event_time_field="date",
        instrument_field="code", columns=tuple((field, field) for field in fields))
    plan.query.field_ids = fields
    plan.query.universe = SimpleNamespace(instruments=(code,))
    recipe = SimpleNamespace(nodes=(*nodes.values(), node))
    opening, catalog = open_plan()
    validate_project_strategy_recipe(recipe, admission, {"daily": plan.query, "open": opening.query},
        query_plans={"daily": plan, "open": opening}, catalog=catalog)
    adapter._validate_bindings(declaration)


@pytest.mark.parametrize("columns", [("avg",), ("close", "avg")])
@pytest.mark.parametrize("asset,frequency", [("cn_stock", "1m"), ("cn_stock", "1d"), ("cn_etf", "1m")])
def test_native_avg_binding_outside_frozen_query_is_rejected(monkeypatch, columns, asset, frequency):
    with pytest.raises(ResearchPackageError, match="绑定列超出冻结查询列"):
        validate_native_quotes(monkeypatch, columns, frequency, asset)


@pytest.mark.parametrize("columns", [("close",), ("volume",), ("open", "high", "low", "close", "volume")])
@pytest.mark.parametrize("asset,frequency", [("cn_stock", "1m"), ("cn_stock", "1d"), ("cn_etf", "1m")])
def test_native_ohlcv_binding_remains_supported(monkeypatch, columns, asset, frequency):
    validate_native_quotes(monkeypatch, columns, frequency, asset)
