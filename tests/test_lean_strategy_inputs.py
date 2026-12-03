"""正式输入到LEAN日数据流的批次、可见性及来源边界，不使用数据库。"""
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from research_pipeline.domain import InstrumentKey, load_session_policy_bundle
from research_pipeline.domain.minute_scope_input import write_minute_scope_input
from research_pipeline.domain.lean_algorithm import LeanAlgorithm, LeanAlgorithmLimits, LeanDataBinding, LeanStrategyDeclaration
from research_pipeline.runtime.lean import inputs as adapter
from research_pipeline.runtime.lean import market_io as lean_market_source
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from minute_rule_fixture import _bundle
from tests.test_strategy_snapshot_input import member


A = InstrumentKey("000001.XSHE", "cn_stock", "XSHE", "CNY", "stock")
TZ = ZoneInfo("Asia/Shanghai")
AT = datetime(2024, 1, 2, 9, 31, tzinfo=TZ)


def test_action_reference_selects_visible_revision_and_falls_back_for_missing_keys(tmp_path, monkeypatch):
    day = "2024-01-02"
    path = tmp_path / "daily-reference.parquet"
    code = A.instrument_id
    pq.write_table(pa.table({
        "instrument_id": [code] * 3,
        "trading_date": [day] * 3,
        "prices_revision": [1, 3, 2],
        "prices_available_at": [f"{day}T09:00:00+08:00", f"{day}T09:30:01+08:00", f"{day}T09:30:00+08:00"],
        "prices_status": ["supported"] * 3,
        "prices_reference_price_kind": [None, "previous_close", "previous_close"],
        "prices_reference_price_units": pa.array([None, 1020, 1010], type=pa.int64()),
        "prices_reference_previous_close_units": pa.array([1000, None, None], type=pa.int64()),
    }), path)
    rules_path = tmp_path / "rules.parquet"
    pq.write_table(pa.table({
        "rule_id": pa.array([], type=pa.string()),
        "instrument_id": pa.array([], type=pa.string()),
    }), rules_path)
    missing = ("000002.XSHE", day)
    calls = []

    def fallback(_files, asset_class, keys):
        assert asset_class == "cn_stock"
        calls.append(keys)
        return {missing: 990}

    monkeypatch.setattr(adapter, "_rule_action_reference_units", fallback)
    assert adapter.action_reference_units(
        {"daily_reference_path": path, "rules_path": rules_path}, "cn_stock",
        ((code, day), missing, (code, day)),
    ) == {(code, day): 1010, missing: 990}
    assert calls == [(missing,)]


def bar(**changes):
    return {**dict(instrument=A.instrument_id, bar_start=AT - timedelta(minutes=1), bar_end=AT,
        available_time=AT, trading_date=AT.date(), interval_minutes=1, completed=True, quality_status="pass",
        open=10.005, high=10.02, low=10., close=10.01, volume=1000), **changes}


class FakeMarketSource:
    frequency = "1m"
    source_identity = "a" * 64

    def __init__(self, batches):
        self.set_batches(batches)
        self.closed = False
        self.calls = []
        self.statistics = {"rows": 0}

    def set_batches(self, batches):
        self.batches = tuple(batches)
        self.dates = tuple(sorted({day.isoformat() for batch in self.batches
                                   for day in pc.unique(batch.column("trading_date")).to_pylist()}))
        if self.dates:
            self.plan = SimpleNamespace(start_at=datetime.fromisoformat(self.dates[0] + "T09:30:00+08:00"),
                                        visible_end=datetime.fromisoformat(self.dates[-1] + "T15:00:00+08:00"))
        self.execution_windows = {day: dict(start_at=day + "T09:30:00+08:00",
            end_at=day + "T15:00:00+08:00", session_open_at=day + "T09:30:00+08:00",
            session_close_at=day + "T15:00:00+08:00") for day in self.dates}

    def native_minute_manifest(self):
        return {"partitions": [], "memory_bytes": 32 * 1024**2, "schedules": []}

    def get_day(self, day):
        raise AssertionError(f"Python不得读取分钟行情：{day}")

    def close(self):
        self.closed = True


@contextmanager
def prepared(context, parameters, declared, bundle, root):
    result = None
    try:
        result = adapter.prepare_lean_inputs(context, parameters, declared, bundle, root)
        adapter._write_json(root / "input.json", result["_input_manifest"])
        adapter._write_json(root / "strategy-input.json", result["_strategy_input"])
        yield result
    finally:
        if result is not None:
            result["_market_source"].close()
        context.test_market_source.close()


def frozen_scope(tmp_path, rules):
    calendar = load_session_policy_bundle()
    plan = tmp_path / "plan"
    reference = write_minute_scope_input(plan, name="market", calendar=calendar, rules=rules)

    class FrozenScope:
        root = plan

        def has_admitted_coverage(self, **request):
            return False

        @property
        def rules(self):
            raise AssertionError("现货分钟不得恢复整包规则")

    scope = FrozenScope()
    scope.reference = reference
    scope.calendar = calendar
    return scope


def setup(tmp_path, monkeypatch):
    rules = _bundle()
    scope = frozen_scope(tmp_path, rules)
    source = tmp_path / "bundle/sources/pkg"
    source.mkdir(parents=True)
    (source / "strategy.py").write_text("def dispatch(context, event, state): return state\n", encoding="utf-8")
    algorithm = LeanAlgorithm(language="Python", entry_file="pkg/strategy.py", type_name="ResearchAlgorithm")
    manifest = SimpleNamespace(bundle_hash="b" * 64, lean_algorithm=algorithm,
        operator_spec=SimpleNamespace(parameters=()), to_dict=lambda: {"lean_algorithm": algorithm.to_dict()})
    monkeypatch.setattr(adapter, "verify_project_operator_bundle", lambda path: manifest)
    payloads = {"bars": {"price_mode": "raw", "source_snapshot_hash": "a" * 64}, "snapshot": member()}
    monkeypatch.setattr(adapter, "_input_external_payload", lambda context, port: payloads[port])
    monkeypatch.setattr(adapter, "_minute_scope_from_payload", lambda parameters, context: scope)
    market = FakeMarketSource([pa.RecordBatch.from_pylist([bar()]),
        pa.RecordBatch.from_pylist([bar(bar_start=AT, bar_end=AT + timedelta(minutes=1), available_time=AT + timedelta(minutes=1))])])
    monkeypatch.setattr(lean_market_source, "open_market_source", lambda *args, **kwargs: market)
    metadata = tmp_path / "installation/rp-integration/metadata"
    (metadata / "market-hours").mkdir(parents=True)
    (metadata / "market-hours/market-hours-database.json").write_text('{"entries":{}}', encoding="utf-8")
    (metadata / "symbol-properties").mkdir()
    (metadata / "symbol-properties/symbol-properties-database.csv").write_text("jqchina,*,equity,test,CNY,1,0.01,100,0,100\n", encoding="utf-8")
    bindings = [LeanDataBinding(binding_id="quote", input_port="bars", request_id="minute", kind="bars",
        resolution="1m", columns=("open", "high", "low", "close", "volume"))]
    declared = LeanStrategyDeclaration(strategy_id="test", bundle_id=manifest.bundle_hash, algorithm=algorithm,
        input_bindings=tuple(bindings), limits=LeanAlgorithmLimits(initialize_seconds=60, time_step_seconds=60))
    parameters = {"instruments": [A.to_dict()], "minute_scope": scope.reference, "initial_cash_units": 123456,
        "slippage_bps": 5, "slippage_ticks": 0, "participation_ppm": 100000,
        "lean_runtime": {"installation_root": str(tmp_path / "installation")}}
    context = SimpleNamespace(inputs={}, work_dir=tmp_path / "work",
        effective_resource_budget=SimpleNamespace(memory_bytes=256*1024**2, temp_bytes=32*1024**2))
    context.work_dir.mkdir()
    context.test_market_source = market
    return context, parameters, declared, tmp_path / "bundle", tmp_path / "output", payloads


def test_formal_prepare_uses_frozen_rules_without_reading_minute_bars(tmp_path, monkeypatch):
    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)
    context.test_market_source.source_identity = "c" * 64
    original_snapshot = adapter.strategy_snapshot_context
    identities = []

    def snapshot(payload, *, source_bars_hash):
        identities.append(source_bars_hash)
        return original_snapshot(payload, source_bars_hash=source_bars_hash)

    monkeypatch.setattr(adapter, "strategy_snapshot_context", snapshot)
    with prepared(context, parameters, declared, bundle, root) as result:
        assert result["days"] == 1
        control = json.loads((root / "input.json").read_text(encoding="utf-8"))
        assert control["dates"] == ["2024-01-02"]
        assert control["source_kind"] == "frozen_minute_parquet" and control["frequency"] == "1m"
        assert control["asset_class"] == "cn_stock"
        assert "endpoint" not in control and "rules_only" not in control
        paths = control["rules_parquet"]
        assert paths["scope"] == parameters["minute_scope"]
        assert Path(paths["rules_path"]) == tmp_path / "plan/minute-scopes/market/rules.parquet"
        assert Path(paths["parameters_path"]) == tmp_path / "plan/minute-scopes/market/parameters.parquet"
        assert control["minute_parquet"] == context.test_market_source.native_minute_manifest()
        assert not list(root.rglob("*.parquet"))
        assert "_day_stream" not in result
        assert identities == [context.test_market_source.source_identity]
        assert result["_market_source"] is context.test_market_source
    assert context.test_market_source.closed
    strategy = json.loads((root / "strategy-input.json").read_text(encoding="utf-8"))
    assert strategy["initial_cash_units"] == 123456
    assert strategy["algorithm"] == declared.algorithm.to_dict()
    assert json.loads((root / "algorithm-manifest.json").read_text())["lean_algorithm"] == declared.algorithm.to_dict()
    assert (root / "strategy-source/pkg/strategy.py").read_bytes() == (bundle / "sources/pkg/strategy.py").read_bytes()
    assert strategy["parameters"] == {**parameters, "participation_cap_ppm": 100000}
    assert strategy["parameters"]["instruments"] == [A.to_dict()]
    assert strategy["parameters"]["participation_cap_ppm"] == 100000
    assert "source_result" not in strategy and "selection_source" not in strategy
    assert json.loads((root / "actions.json").read_text()) == []
    assert not (root / "snapshot.json").exists()
    assert "daily" not in strategy
    assert "rule_files" not in strategy
    assert (root / "metadata/symbol-properties/symbol-properties-database.csv").read_text().strip().endswith(",1,0,1")


def test_raw_stock_prepare_projects_frozen_actions_without_adjustment_snapshot(tmp_path, monkeypatch):
    from research_pipeline.runtime.adapters import minute_adjustment

    context, parameters, declared, bundle, root, payloads = setup(tmp_path, monkeypatch)
    del payloads["snapshot"]
    context.test_market_source.plan.as_of = AT.replace(hour=15, minute=0)
    parameters["stock_corporate_actions"] = {
        "action_request_id": "actions", "calendar_request_id": "calendar",
        "financial_missing_date_policy": "sellable_date_receivable",
    }
    action = dict(action_id="registered-before-start", revision=1, kind="cash_dividend",
        announcement_available_time="2023-12-29T09:15:00+08:00",
        record_date="2023-12-29", ex_date="2024-01-02", pay_date="2024-01-05",
        cash_per_share_microunits=120_000, source_ref="frozen-actions:registered-before-start")
    calls = []

    def facts(runtime_context, **options):
        assert runtime_context is context
        calls.append(options)
        return {A.instrument_id: [SimpleNamespace(to_dict=lambda: action)]}

    monkeypatch.setattr(minute_adjustment, "compile_stock_action_facts", facts)
    monkeypatch.setattr(adapter, "action_reference_units",
                        lambda files, asset, keys: {(A.instrument_id, "2024-01-02"): 995})
    with prepared(context, parameters, declared, bundle, root) as result:
        assert result["actions"] == result["initial_entitlements"] == 1
        assert "sellable_date_receivable" in result["action_limitations"][0]
    assert calls == [dict(input_port="corporate_actions", action_request_id="actions",
                           calendar_request_id="calendar", instrument_ids=(A.instrument_id,),
                           applicable_start=AT.replace(minute=30), applicable_end=AT.replace(hour=15, minute=0),
                           as_of=AT.replace(hour=15, minute=0), missing_date_policy="sellable_date_receivable",
                           financial_entitlement_exclusions=())]
    event, = json.loads((root / "actions.json").read_text(encoding="utf-8"))
    assert event["cash_per_share"] == 0.12 and event["ex_reference_price"] == 9.95
    strategy = json.loads((root / "strategy-input.json").read_text(encoding="utf-8"))
    assert strategy["initial_entitlements"][0]["quantity"] == 0
    assert "stock_corporate_actions" not in strategy["parameters"]


def test_stock_strategy_actions_require_complete_requests_from_the_bound_bundle():
    from datetime import date
    from research_pipeline.data_plane.query_ir import DateRangeV1, InstantRangeV2, QueryPurpose
    from research_pipeline.packages.project_strategy_admission import validate_stock_strategy_actions

    begin = AT.replace(minute=30)
    end = AT.replace(hour=15, minute=0) + timedelta(microseconds=1)
    bars = SimpleNamespace(dataset_id="cn_equity.minute_bar", adjustment="raw",
                           time_range=InstantRangeV2(begin, end), visible_end_at=end)
    action = SimpleNamespace(
        dataset_id="cn_corporate_action.events", purpose=QueryPurpose.FEATURE,
        time_range=DateRangeV1(begin.date(), end.date()), universe=SimpleNamespace(instruments=(A.instrument_id,)),
        filters=(), limit=None, as_of=None,
    )
    calendar = SimpleNamespace(
        dataset_id="cn_market.trading_sessions", purpose=QueryPurpose.FEATURE,
        time_range=DateRangeV1(date(2023, 12, 28), end.date()), field_ids=("fld_cn_trade_day",),
        filters=(), limit=None, as_of=None,
    )
    admission = SimpleNamespace(operator_id="data.catalog.admission", parameters={"request_ids": ("actions", "calendar")})
    materialize = SimpleNamespace(operator_id="data.columnar.materialize",
                                  inputs=[SimpleNamespace(input_port="admission", source_node_id="admit")])
    node = SimpleNamespace(parameters={"stock_corporate_actions": {
        "action_request_id": "actions", "calendar_request_id": "calendar"}},
        inputs=[SimpleNamespace(input_port="corporate_actions", source_node_id="facts")])
    args = (node, {"admit": admission, "facts": materialize}, {"actions": action, "calendar": calendar},
            bars, {A.instrument_id})
    validate_stock_strategy_actions(*args)
    calendar.as_of = "2023-12-29"
    with pytest.raises(ValueError, match="覆盖"):
        validate_stock_strategy_actions(*args)
    calendar.as_of = None
    admission.parameters["request_ids"] = ("actions",)
    with pytest.raises(ValueError, match="同一正式Catalog"):
        validate_stock_strategy_actions(*args)


@pytest.mark.parametrize("kind", ["previous_close", "issue_price"])
def test_explicit_reference_reaches_lean_without_becoming_false_ex_reference(tmp_path, monkeypatch, kind):
    from minute_rule_fixture import _rebundle

    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)
    payload = _bundle().to_dict()
    for row in payload["rules"]:
        if row["instrument_id"] != A.instrument_id:
            continue
        if row["rule_id"].endswith(".instrument_lifecycle.v1"):
            row["parameters"]["listing_phase"] = "ipo" if kind == "issue_price" else "regular"
        if row["rule_id"].endswith(".price_limit.v1"):
            values = row["parameters"]
            values.pop("reference_previous_close_units")
            values.pop("price_limit_ratio_ppm")
            values.update(reference_price_kind=kind, reference_price_units=1000,
                          price_limit_up_ratio_ppm=440000, price_limit_down_ratio_ppm=360000,
                          high_limit_units=1440, low_limit_units=640)
            later_rule = row
    payload["rules"].append({**later_rule, "revision": later_rule["revision"] + 1,
        "available_at": "2024-01-02T10:00:00+08:00",
        "parameters": {**later_rule["parameters"], "reference_price_units": 2000,
                       "high_limit_units": 2880, "low_limit_units": 1280}})
    rules = _rebundle(payload)
    scope = frozen_scope(tmp_path / "revised", rules)
    parameters["minute_scope"] = scope.reference
    monkeypatch.setattr(adapter, "_minute_scope_from_payload", lambda *args: scope)
    reference_checks = []

    def actions(financial, symbols, dates, reference, *, load_references, **kwargs):
        key = (A.instrument_id, dates[0])
        if kind == "previous_close":
            assert load_references([key]) == {key: 1000}
        else:
            with pytest.raises(ValueError, match="公司行动缺少封存除权参考价"):
                load_references([key])
        reference_checks.append(kind)
        return [], []

    monkeypatch.setattr(adapter, "_actions", actions)
    with prepared(context, parameters, declared, bundle, root) as result:
        assert "_day_stream" not in result
    assert reference_checks == [kind]


def test_failed_spot_rule_preparation_closes_market(tmp_path, monkeypatch):
    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)

    def fail(*args, **kwargs):
        raise ValueError("规则不可见")

    monkeypatch.setattr(adapter, "_actions", fail)
    with pytest.raises(ValueError, match="规则不可见"):
        adapter.prepare_lean_inputs(context, parameters, declared, bundle, root)
    assert context.test_market_source.closed


@pytest.mark.parametrize("change", [dict(completed=False), dict(interval_minutes=5), dict(quality_status="fail"),
    dict(available_time=AT + timedelta(minutes=1)), dict(volume=1.5), dict(close=None)])
def test_bar_contract_rejects_unusable_or_future_input(change):
    with pytest.raises((ValueError, pa.ArrowException)):
        adapter._convert_bar_batch(pa.RecordBatch.from_pylist([bar(**change)]), [A.instrument_id])


def test_repeated_prices_keep_half_up_and_input_order():
    prices = [10.005, 2.675, 10.005, 0.015, 2.675, 10.004]
    batch = pa.RecordBatch.from_pylist([bar(open=value) for value in prices])
    actual = adapter._convert_bar_batch(batch, [A.instrument_id])
    assert actual.column("open_units").to_pylist() == [1001, 268, 1001, 2, 268, 1000]
    assert actual.column("instrument_id").to_pylist() == [A.instrument_id] * len(prices)


def test_frozen_rules_preserve_consecutive_dates_without_parsing_minute_bars(tmp_path, monkeypatch):
    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)
    def rows(minute):
        return [bar(bar_start=AT.replace(day=day, minute=minute)-timedelta(minutes=1),
                    bar_end=AT.replace(day=day, minute=minute),
                    available_time=AT.replace(day=day, minute=minute), trading_date=AT.replace(day=day).date(),
                    close=10+minute/100, high=11.)
                for day in (2, 3)]
    context.test_market_source.set_batches([pa.RecordBatch.from_pylist(rows(31)), pa.RecordBatch.from_pylist(rows(32))])
    with prepared(context, parameters, declared, bundle, root) as result:
        assert "_day_stream" not in result
        assert result["dates"] == ["2024-01-02", "2024-01-03"]
        assert context.test_market_source.calls == []
    assert not list(root.rglob("*.parquet"))


def test_bindings_price_mode_and_existing_output_fail_explicitly(tmp_path, monkeypatch):
    context, parameters, declared, bundle, root, payloads = setup(tmp_path, monkeypatch)
    bad = replace(declared, input_bindings=(replace(declared.input_bindings[0], input_port="research"),))
    with pytest.raises(ValueError, match="唯一执行行情绑定"):
        adapter.prepare_lean_inputs(context, parameters, bad, bundle, root)
    payloads["bars"]["price_mode"] = "pre"
    with pytest.raises(ValueError, match="raw"):
        adapter.prepare_lean_inputs(context, parameters, declared, bundle, root)
    payloads["bars"]["price_mode"] = "raw"
    root.mkdir()
    (root / "previous.json").write_text("{}")
    with pytest.raises(ValueError, match="旧run"):
        adapter.prepare_lean_inputs(context, parameters, declared, bundle, root)
    context.test_market_source.close()


@pytest.mark.parametrize("field", ["minute_scope", "rule_bundle_hash"])
def test_prepare_rejects_source_scope_or_rules_mismatch(tmp_path, monkeypatch, field):
    context, parameters, declared, bundle, root, payloads = setup(tmp_path, monkeypatch)
    if field == "minute_scope":
        payloads["bars"][field] = {"name": "other"}
    else:
        parameters[field] = "f" * 64
    try:
        with pytest.raises(ValueError, match="scope"):
            adapter.prepare_lean_inputs(context, parameters, declared, bundle, root)
        assert context.test_market_source.calls == []
    finally:
        context.test_market_source.close()




def test_native_binding_preserves_explicit_research_source(tmp_path, monkeypatch):
    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)
    declared = replace(declared, input_bindings=(*declared.input_bindings, LeanDataBinding(
        binding_id="daily-research", input_port="research", request_id="daily", kind="bars",
        resolution="1d", columns=("close",))))
    with prepared(context, parameters, declared, bundle, root) as result:
        assert "_day_stream" not in result
        strategy = json.loads((root / "strategy-input.json").read_text(encoding="utf-8"))
        assert strategy["declaration"]["input_bindings"][1]["request_id"] == "daily"
        assert strategy["declaration"]["input_bindings"][1]["resolution"] == "1d"


def test_action_projection_keeps_revision_visibility_and_empty_initial_entitlement():
    action = dict(action_id="formal-action", revision=2, kind="cash_dividend", announcement_available_time="2024-01-01T12:00:00+08:00",
        record_date="2024-01-01", ex_date="2024-01-02", pay_date="2024-01-03", cash_per_share_units=12,
        cash_per_share_microunits=0, ratio_numerator=0, ratio_denominator=1, shares_arrival_date=None,
        shares_sellable_date=None, source_ref="formal-snapshot:dividend")
    context = {"adjustment_snapshots": {A.instrument_id: {"financial_corporate_actions": [action]}}}
    events, seeds = adapter._actions(context, [A.instrument_id], ["2024-01-02", "2024-01-03"], lambda code, day: 1000)
    assert events[0]["cash_per_share"] == 0.12
    assert events[0]["revision"] == 2 and events[0]["available_at"] == action["announcement_available_time"]
    assert events[0]["ex_reference_price"] == 10
    assert seeds[0]["quantity"] == 0 and seeds[0]["source_ref"].endswith(action["source_ref"])
    with pytest.raises(ValueError, match="覆盖"):
        adapter._actions(context, [A.instrument_id, "600000.XSHG"], ["2024-01-02"], lambda code, day: 1000)


@pytest.mark.parametrize("ex_date,expected_events", [("2024-01-01", 0), ("2024-01-04", 1)])
def test_action_dependencies_only_read_ex_reference_inside_execution_window(ex_date, expected_events):
    action = dict(action_id="window-action", revision=1, kind="cash_dividend",
        announcement_available_time="2023-12-28T09:30:00+08:00", record_date="2023-12-29",
        ex_date=ex_date, pay_date="2024-01-05", cash_per_share_units=12,
        ratio_numerator=1, ratio_denominator=1, source_ref="formal-snapshot:dividend")
    context = {"adjustment_snapshots": {A.instrument_id: {"financial_corporate_actions": [action]}}}
    def unavailable_reference(code, day):
        pytest.fail("窗口外除权不能隐式读取未声明的历史或未来参考价")
    events, seeds = adapter._actions(context, [A.instrument_id],
        ["2024-01-02", "2024-01-03"], unavailable_reference)
    assert len(events) == expected_events
    assert len(seeds) == expected_events
    if events:
        assert events[0]["ex_reference_price"] is None
        assert seeds[0]["quantity"] == 0


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("before_record", [False, True])
def test_action_seed_selects_registration_visible_revision_once(reverse, before_record):
    original = dict(action_id="seed-action", revision=1, kind="cash_dividend",
        announcement_available_time="2024-01-01T09:00:00+08:00", record_date="2024-01-01",
        ex_date="2024-01-03", pay_date="2024-01-04", cash_per_share_units=10,
        source_ref="formal-snapshot:original")
    revised = dict(original, revision=2, cash_per_share_units=20, source_ref="formal-snapshot:revised",
        announcement_available_time="2024-01-01T14:00:00+08:00" if before_record else "2024-01-01T16:00:00+08:00")
    versions = [revised, original] if reverse else [original, revised]
    context = {"adjustment_snapshots": {A.instrument_id: {"financial_corporate_actions": versions}}}
    events, seeds = adapter._actions(context, [A.instrument_id], ["2024-01-02"],
        lambda *args: pytest.fail("窗口后的除权不读取参考价"))
    selected = revised if before_record else original
    assert len(events) == 2
    assert seeds == [dict(action_id="seed-action", revision=selected["revision"], quantity=0,
        record_at="2024-01-01T15:00:00+08:00", source_ref="initial_empty_portfolio:" + selected["source_ref"])]


@pytest.mark.parametrize("reverse", [False, True])
def test_action_seed_rejects_versions_not_visible_at_registration(reverse):
    original = dict(action_id="late-action", revision=1, kind="cash_dividend",
        announcement_available_time="2024-01-01T16:00:00+08:00", record_date="2024-01-01",
        ex_date="2024-01-03", pay_date="2024-01-04", cash_per_share_units=10,
        source_ref="formal-snapshot:late-original")
    revised = dict(original, revision=2, announcement_available_time="2024-01-01T17:00:00+08:00")
    versions = [revised, original] if reverse else [original, revised]
    context = {"adjustment_snapshots": {A.instrument_id: {"financial_corporate_actions": versions}}}
    with pytest.raises(ValueError, match="登记时没有可见行动版本：late-action"):
        adapter._actions(context, [A.instrument_id], ["2024-01-02"],
            lambda *args: pytest.fail("窗口后的除权不读取参考价"))


def test_intraday_empty_portfolio_does_not_seed_morning_ex_rights():
    action = dict(action_id="morning-ex", revision=1, kind="cash_dividend",
        announcement_available_time="2023-12-28T09:30:00+08:00", record_date="2024-01-01",
        ex_date="2024-01-02", pay_date="2024-01-03", cash_per_share_units=12,
        source_ref="formal-snapshot:dividend")
    context = {"adjustment_snapshots": {A.instrument_id: {"financial_corporate_actions": [action]}}}
    events, seeds = adapter._actions(context, [A.instrument_id], ["2024-01-02"],
        lambda *args: pytest.fail("初始空仓不能读取启动前除权参考价"),
        start_at=datetime.fromisoformat("2024-01-02T13:00:00+08:00"))
    assert events == seeds == []


def test_worker_parameters_use_formal_projection_and_required_host_fields(tmp_path, monkeypatch):
    from research_pipeline.extensions import ParameterSpec, ParameterType
    context, parameters, declared, bundle, root, _ = setup(tmp_path, monkeypatch)
    parameters["strategy_worker_projection"] = {"parameters": ["instruments"]}
    parameters["strategy_rules"] = [{"revision": 2, "available_at": "2024-01-09T00:00:00+08:00"}]
    parameters["private_unprojected"] = "不向策略交付"
    spec = SimpleNamespace(parameters=tuple(ParameterSpec(name, ParameterType.JSON)
        for name in ("instruments", "strategy_worker_projection")))
    manifest = SimpleNamespace(bundle_hash=declared.bundle_id, lean_algorithm=declared.algorithm, operator_spec=spec,
        to_dict=lambda: {"lean_algorithm": declared.algorithm.to_dict()})
    monkeypatch.setattr(adapter, "verify_project_operator_bundle", lambda path: manifest)
    with prepared(context, parameters, declared, bundle, root) as result:
        assert "_day_stream" not in result
    strategy = json.loads((root / "strategy-input.json").read_text(encoding="utf-8"))
    expected = dict(instruments=parameters["instruments"], strategy_worker_projection={"parameters": ["instruments"]},
                    slippage_bps=5, slippage_ticks=0, participation_cap_ppm=100000)
    assert strategy["parameters"] == json.loads(json.dumps(expected))
    assert "private_unprojected" not in strategy["parameters"]
    assert strategy["parameters"]["slippage_bps"] == 5
    assert "host_parameters" not in strategy
