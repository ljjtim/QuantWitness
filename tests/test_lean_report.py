"""LEAN报告直接读取Result的正式指标、日终及订单表。"""
import json
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.evidence.lean_report import (
    LEAN_REPORT_VERSION, build_default_lean_report_request, read_lean_report_data,
    summarize_spot_execution_diagnostics,
)
from research_pipeline.evidence.qlib_report import validate_report_request, render_qlib_report
from research_pipeline.results import ResultSnapshot
from research_pipeline.platform.lean_contract import LEAN_ARTIFACT_TYPE, LEAN_SCHEMA_IDS
from research_pipeline.platform.lean_contract import LEAN_EXECUTION_SCHEMAS, encode_lean_execution_row
from research_pipeline.results.metrics import metrics_from_snapshot
from test_lean_metrics import metric_snapshot, observations


def report_case():
    snapshot = metric_snapshot()
    daily, orders = observations()
    tables = dict(snapshot.tables)
    manifests = list(snapshot.bundle.tables)
    for name in LEAN_SCHEMA_IDS:
        rows = daily if name == "daily" else orders if name == "orders" else []
        schema = LEAN_SCHEMA_IDS[name]
        tables[schema] = execution_table(name, rows)
        manifests.append(SimpleNamespace(table_id="lean_"+name, schema_id=schema, artifact_key="simulation-artifact",
                                         artifact_type=LEAN_ARTIFACT_TYPE))
    snapshot.bundle.tables = manifests
    snapshot.bundle.support_files = ()
    snapshot = ResultSnapshot(snapshot.bundle, snapshot.directory, tables, {})
    return SimpleNamespace(snapshot=snapshot, metrics=metrics_from_snapshot(snapshot))


def execution_table(name, rows):
    return pa.Table.from_pylist(
        [encode_lean_execution_row(name, row) for row in rows], schema=LEAN_EXECUTION_SCHEMAS[name],
    )


def request():
    return {"contract_version": LEAN_REPORT_VERSION, "result_id": "result.lean",
            "tables": {**{name: "lean_" + name for name in LEAN_SCHEMA_IDS}, "metrics": "lean_metrics"},
            "budget": {"max_rows": 1000, "memory_bytes": 64*1024**2}}


def test_public_report_request_routes_to_lean_and_reads_formal_metrics():
    context = report_case()
    assert validate_report_request(request()) == request()
    rows, metrics = read_lean_report_data(context, request())
    assert len(rows["daily"]) == 2
    assert metrics["project.lean.fee_total@2.0.0"].value == pytest.approx(1.2)


@pytest.mark.parametrize("conflict", ["missing", "duplicate", "artifact", "artifact_type", "model"])
def test_default_lean_request_refuses_ambiguous_or_model_result(conflict):
    bundle = report_case().snapshot.bundle
    if conflict == "missing":
        bundle.tables.pop()
    elif conflict == "duplicate":
        bundle.tables.append(bundle.tables[-1])
    elif conflict == "artifact":
        bundle.tables[-1].artifact_key = "other-artifact"
    elif conflict == "artifact_type":
        bundle.tables[-1].artifact_type = "project.other"
    else:
        bundle.tables.append(SimpleNamespace(schema_id="model.predictions", artifact_type="research.model-locked-holdout.v2"))
    with pytest.raises(ValueError, match="必须显式提供 --request"):
        build_default_lean_report_request(bundle)


def test_disk_account_rejects_changed_content(tmp_path):
    import hashlib
    from test_lean_futures_results import futures_report_context
    from research_pipeline.results.errors import ResultContractError

    context, req = futures_report_context()
    original = context.snapshot.support_bytes["lean/account.json"]
    table = next(item for item in context.snapshot.bundle.tables if item.table_id == req["tables"]["daily"])
    account = tmp_path / "account.json"
    account.write_bytes(original)
    context.snapshot.bundle.support_files = (SimpleNamespace(artifact_key=table.artifact_key,
        source_path="lean/account.json", relative_path=account.name,
        content_hash=hashlib.sha256(original).hexdigest()),)
    context.snapshot = ResultSnapshot(context.snapshot.bundle, tmp_path, context.snapshot.tables, {})
    read_lean_report_data(context, req)
    account.write_bytes(original + b" ")
    with pytest.raises(ResultContractError, match="hash"):
        read_lean_report_data(context, req)


@pytest.mark.parametrize("has_terminal_event", [False, True])
def test_spot_terminal_report_uses_formal_zero_marks_and_actual_valuation_time(has_terminal_event):
    from research_pipeline.evidence.lean_report import render_lean_report
    from research_pipeline.platform.lean_contract import LEAN_METRICS_SCHEMA_ID
    from research_pipeline.research.lean_metrics import lean_metrics_table

    context = report_case()
    daily, orders = observations()
    for row in daily:
        row["valuation_at"] = row["date"] + "T15:00:00+08:00"
    terminal = dict(equity=10, cash=10, terminal_observation_at="2024-01-10T15:00:00+08:00",
        valuation_at="2024-01-10T15:00:00+08:00",
        valuation_marks=[dict(instrument_id="000001.XSHE", source="delisted_zero", price=0)])
    tables = dict(context.snapshot.tables)
    tables[LEAN_METRICS_SCHEMA_ID] = lean_metrics_table(daily, orders, initial_equity=100, final_account=terminal)
    tables[LEAN_SCHEMA_IDS["daily"]] = execution_table("daily", daily)
    if has_terminal_event:
        event = {key: value for key, value in terminal.items() if key != "terminal_observation_at"}
        tables[LEAN_SCHEMA_IDS["account_events"]] = execution_table("account_events", [dict(event, reason="terminal")])
    context.snapshot.bundle.support_files = (SimpleNamespace(artifact_key="simulation-artifact",
        source_path="lean/account.json", relative_path="support/account.json"),)
    snapshot = ResultSnapshot(context.snapshot.bundle, context.snapshot.directory, tables,
        {"lean/account.json": json.dumps(terminal).encode("utf-8")})
    context = SimpleNamespace(snapshot=snapshot, metrics=metrics_from_snapshot(snapshot))
    rows, metrics = read_lean_report_data(context, request())
    assert rows["daily"][-1]["equity"] == 99
    assert rows["research_daily"][-1]["research_equity"] == 10
    assert rows["research_daily"][-1]["research_cash"] == 10
    assert metrics["project.lean.total_return@2.0.0"].value == pytest.approx(-0.9)
    output = render_lean_report(context, request(), result_summary="退市账户")
    assert "2024-01-10T15:00:00+08:00" in output
    assert "观察尾部不增加交易日" in output
    assert "研究现金" in output and "实际估值时间" in output
    assert "期货研究权益净值" not in output


@pytest.mark.parametrize("failure", ["wrong_result", "budget_rows", "budget_bytes", "wrong_schema", "other_artifact", "unproved_metrics", "intents_schema", "trace_schema"])
def test_report_rejects_unbound_tables_or_unproved_metrics(failure):
    context, req = report_case(), request()
    if failure == "wrong_result":
        req["result_id"] = "other"
    if failure == "budget_rows":
        req["budget"]["max_rows"] = 1
    if failure == "budget_bytes":
        req["budget"]["memory_bytes"] = 1
    if failure == "wrong_schema":
        context.snapshot.bundle.tables[-1].schema_id = "wrong"
    if failure in {"intents_schema", "trace_schema"}:
        name = failure.removesuffix("_schema")
        next(table for table in context.snapshot.bundle.tables if table.table_id == "lean_" + name).schema_id = "wrong"
    if failure == "other_artifact":
        context.snapshot.bundle.tables[-1].artifact_key = "other"
    if failure == "unproved_metrics":
        context.metrics = ()
    with pytest.raises(ValueError):
        read_lean_report_data(context, req)


def test_html_is_self_contained_and_displays_execution_summary():
    pytest.importorskip("plotly")
    context = report_case()
    _, orders = observations()
    orders[-1]["message"] = "<em>待处理</em>"
    context.snapshot = replace(context.snapshot, tables={
        **context.snapshot.tables, LEAN_SCHEMA_IDS["orders"]: execution_table("orders", orders),
    })
    result = render_qlib_report(context, request(), result_summary="执行成功；研究观察")
    assert "LEAN研究报告" in result and "累计收益率" in result
    assert "执行成功；研究观察" in result
    assert result.index("执行摩擦与委托终态诊断") < result.index("原生订单事件")
    assert "<th>有成交订单数</th><td>2</td></tr>" in result
    assert "<th>分笔成交占有成交订单比例</th><td>50.00%</td>" in result
    assert "<td>其他原因</td><td>1</td><td>&lt;em&gt;待处理&lt;/em&gt;</td>" in result
    assert "<em>待处理</em>" not in result
    assert "plotly.js" in result
    assert '<script src="https://' not in result
    title = "逐日成交与费用"
    assert title in result or json.dumps(title, ensure_ascii=True)[1:-1] in result


def test_spot_diagnostics_handles_empty_orders_and_accounts():
    result = summarize_spot_execution_diagnostics([], [])
    assert result["unique_orders"] == result["filled_orders"] == result["multi_fill_orders"] == 0
    assert result["fill_rate"] == result["multi_fill_ratio"] == result["active_capital_utilization_mean"] == 0.0
    assert result["active_days"] == result["empty_days"] == sum(result["terminal_breakdown"].values()) == 0
    assert result["non_filled_reasons"] == []


def test_spot_diagnostics_separates_budget_remainder_rejection_and_protection_price():
    orders = [
        dict(order_id=None, status="Filled", quantity=99),
        dict(order_id=1, status="PartiallyFilled", quantity=Decimal("-100")),
        dict(order_id=2, status="PartiallyFilled", quantity=100),
        dict(order_id=1, status=" Filled ", quantity=-100, message="涨停"),
        dict(order_id=2, status="Invalid", quantity=0, message="剩余含费预算或现金不足历史最低申报量，金额订单终止"),
        dict(order_id=3, status="Submitted", quantity=0, message="市价保护价不足"),
        dict(order_id=3, status="Cancelled", quantity=0, message="The order has expired"),
        dict(order_id=4, status="Invalid", quantity=0, message="不符合申报单位" * 10),
    ]
    result = summarize_spot_execution_diagnostics(orders, [])
    assert result["unique_orders"] == 4
    assert result["filled_orders"] == 2 and result["fill_rate"] == 0.5
    assert result["multi_fill_orders"] == 1 and result["multi_fill_ratio"] == 0.5
    assert result["terminal_breakdown"] == {
        "filled_complete": 1, "budget_remainder_terminated": 1, "partial_expired_or_canceled": 0,
        "zero_fill_canceled": 1, "rejected_invalid": 1, "other_open_or_unknown": 0,
    }
    assert sum(result["terminal_breakdown"].values()) == result["unique_orders"]
    assert result["non_filled_reasons"] == [
        {"reason": "金额买单尾款不足1手终止", "count": 1},
        {"reason": "市价保护价拦截", "count": 1},
        {"reason": "其他原因", "count": 1, "example": ("不符合申报单位" * 10)[:40]},
    ]


def test_spot_diagnostics_counts_partial_cancel_open_orders_and_active_days():
    result = summarize_spot_execution_diagnostics([
        dict(order_id=1, status="PartiallyFilled", quantity=100),
        dict(order_id=1, status="Canceled", message="EXPIRED"),
        dict(order_id=2, status="PartiallyFilled", quantity=0),
    ], [
        dict(equity=100, cash=100),
        dict(equity=100, cash=0),
        dict(equity=100, cash=0, research_equity=50, research_cash=25),
        dict(equity=100, cash=99),
        dict(equity=0, cash=0),
    ])
    assert result["filled_orders"] == 1
    assert result["terminal_breakdown"]["partial_expired_or_canceled"] == 1
    assert result["terminal_breakdown"]["other_open_or_unknown"] == 1
    assert result["non_filled_reasons"] == [
        {"reason": "当日到期未成撤单", "count": 1}, {"reason": "无引擎消息", "count": 1},
    ]
    assert result["active_days"] == 2 and result["empty_days"] == 3
    assert result["active_capital_utilization_mean"] == 0.75


@pytest.mark.parametrize(("block", "reason"), [
    ("原生候选成交价超出市价保护价", "市价保护价拦截"),
    ("涨停买入受限", "涨跌停限制"),
    ("跌停卖出受限", "涨跌停限制"),
    ("当时处于停牌状态", "停牌限制"),
    ("当前已完成分钟没有成交量", "分钟成交量受限"),
])
def test_spot_diagnostics_classifies_expiry_by_last_block(block, reason):
    result = summarize_spot_execution_diagnostics([
        dict(order_id=1, status="Submitted", quantity=0),
        dict(order_id=1, status="Canceled", quantity=0, message=f"The order has expired. [last_block: {block}]"),
    ], [])
    assert result["terminal_breakdown"]["zero_fill_canceled"] == 1
    assert result["non_filled_reasons"] == [{"reason": reason, "count": 1}]


def test_spot_diagnostics_counts_canceled_budget_remainder_as_normal_termination():
    result = summarize_spot_execution_diagnostics([
        dict(order_id=1, status="PartiallyFilled", quantity=100),
        dict(order_id=1, status="Canceled", quantity=0, message="剩余含费预算或现金不足历史最低申报量，金额订单正常结束"),
    ], [])
    assert result["filled_orders"] == 1
    assert result["terminal_breakdown"]["budget_remainder_terminated"] == 1
    assert result["terminal_breakdown"]["partial_expired_or_canceled"] == 0
    assert result["terminal_breakdown"]["rejected_invalid"] == 0
    assert result["non_filled_reasons"] == [{"reason": "金额买单尾款不足1手终止", "count": 1}]


@pytest.mark.parametrize("market", ["stock", "futures"])
def test_html_projects_parquet_columns_and_preserves_display(monkeypatch, tmp_path, market):
    pytest.importorskip("plotly")
    import plotly.io
    from research_pipeline.evidence.lean_report import render_lean_report

    if market == "futures":
        from test_lean_futures_results import futures_report_context
        context, req = futures_report_context()
    else:
        context, req = report_case(), request()
    monkeypatch.setattr(plotly.io, "to_html", lambda figure, **kwargs: figure.to_json())
    expected = render_lean_report(context, req, result_summary="正式研究结果")
    tables = dict(context.snapshot.tables)
    skipped = {"intents", "trace"}
    if market == "stock":
        skipped.add("fills")
        tables[LEAN_SCHEMA_IDS["account_events"]] = execution_table("account_events", [{"reason": "fill"}] * 1500)
    for name in skipped:
        tables[LEAN_SCHEMA_IDS[name]] = execution_table(name, [{}] * 1500)
    for manifest in context.snapshot.bundle.tables:
        path = f"{manifest.table_id}.parquet"
        pq.write_table(tables[manifest.schema_id], tmp_path / path)
        manifest.files = (path,)
    context.snapshot = ResultSnapshot(
        context.snapshot.bundle, tmp_path, {}, context.snapshot.support_bytes,
    )
    reads = []
    original = ResultSnapshot.iter_table_batches
    def read(snapshot, schema_id, **kwargs):
        assert schema_id not in {LEAN_SCHEMA_IDS[name] for name in skipped}
        assert kwargs["columns"]
        reads.append((schema_id, kwargs["columns"], kwargs["filters"]))
        yield from original(snapshot, schema_id, **kwargs)
    monkeypatch.setattr(ResultSnapshot, "iter_table_batches", read)
    actual = render_lean_report(context, req, result_summary="正式研究结果")
    rows, _ = read_lean_report_data(context, req)
    assert "intents" not in rows and "trace" not in rows
    assert reads and actual == expected
    if market == "stock":
        assert rows["account_events"] == []
        assert all(filters for schema, _, filters in reads if schema == LEAN_SCHEMA_IDS["account_events"])
        assert any("message" in columns for schema, columns, _ in reads if schema == LEAN_SCHEMA_IDS["orders"])
    else:
        assert "执行摩擦与委托终态诊断" not in actual
        assert all(columns == ("order_id",) for schema, columns, _ in reads if schema == LEAN_SCHEMA_IDS["orders"])


def test_standard_markdown_and_json_report_include_formal_lean_metrics(tmp_path):
    from research_pipeline.application.report_output import write_result_report
    from research_pipeline.results import ResultContext, ResultRunSummary, build_result_report, render_result_report

    case = report_case()
    case.snapshot.bundle.run = ResultRunSummary(
        "research.test", "a" * 64, None, "b" * 64, "succeeded", "deterministic_serial",
        "2024-01-10T00:00:00+08:00", {"simulation": "succeeded"},
    )
    context = ResultContext(case.snapshot, case.metrics, "research_observation", (), None)
    markdown = render_result_report(context)
    model = build_result_report(context)
    assert "project.lean.total_return@2.0.0" in markdown
    assert "project.lean.fee_total@2.0.0" in markdown
    output = tmp_path / "report.json"
    write_result_report(output, output_format="json", markdown=markdown, report=model.to_dict())
    document = json.loads(output.read_text(encoding="utf-8"))
    assert len(document["report"]["metrics"]) == 14
    assert "verification_hash" not in document["report"]
    assert document["report"]["claim_level"] == "research_observation"


def _formal_report_result(tmp_path, market, *, large_message=False):
    from hashlib import sha256

    from research_pipeline.evidence.lean_report import REPORT_SCHEMAS
    from research_pipeline.platform import canonical_json, typed_canonical_hash
    from research_pipeline.platform.lean_contract import LEAN_ARTIFACT_TYPE, LEAN_METRICS_PATH, LEAN_PATHS
    from research_pipeline.results import (
        ResultBundle, ResultInputRevision, ResultRunSummary, ResultSpec, ResultSupportFile,
        ResultTableManifest, ResultTableSpec,
    )
    from test_lean_futures_results import futures_report_context
    from test_result_bundle import _proof, _spec

    key = "a" * 64
    staging = tmp_path / "fixture"
    staging.mkdir()
    support = ()
    if market == "qlib":
        predictions = ResultTableSpec(
            "predictions", "diagnostic", "statistics", "predictions",
            "research.model-validation-predictions.v2", "research.model-predictions.v2", "predictions",
        )
        spec = ResultSpec.build((*_spec().tables, predictions))
        proofs = (_proof(),)
        data = {predictions.schema_id: pa.table({"stage": ["holdout"], "score": [1.0]}),
                _spec().tables[0].schema_id: pa.table({"value": [1.0]})}
    else:
        case = report_case() if market == "stock" else futures_report_context()[0]
        data = case.snapshot.tables
        if large_message:
            _, orders = observations()
            orders[-1]["message"] = "预算" * 200_000
            data = {**data, LEAN_SCHEMA_IDS["orders"]: execution_table("orders", orders)}
        proofs = case.snapshot.bundle.metric_proofs
        spec = ResultSpec.build(tuple(ResultTableSpec(
            "lean_" + name, "primary" if name == "daily" else "diagnostic", "simulation", "simulation",
            LEAN_ARTIFACT_TYPE, schema, LEAN_METRICS_PATH if name == "metrics" else LEAN_PATHS[name],
        ) for name, schema in REPORT_SCHEMAS.items()))
        for source, content in case.snapshot.support_bytes.items():
            relative = f"support/{key}/{source}"
            path = staging / relative
            path.parent.mkdir(parents=True)
            path.write_bytes(content)
            support += (ResultSupportFile(key, LEAN_ARTIFACT_TYPE, source, relative, sha256(content).hexdigest()),)
    manifests = []
    for table in spec.tables:
        relative = f"tables/{table.table_id}/part-0.parquet"
        path = staging / relative
        path.parent.mkdir(parents=True)
        pq.write_table(data[table.schema_id], path)
        manifests.append(ResultTableManifest.build(
            spec=table, artifact_key=key, artifact_manifest_hash=key,
            files={relative: sha256(path.read_bytes()).hexdigest()},
            schema_hashes={relative: typed_canonical_hash({"schema": str(pq.read_schema(path))})},
            row_counts={relative: data[table.schema_id].num_rows},
        ))
    bundle = ResultBundle.build(
        project_id="report_fixture", run_id=key, package_hash=key, plan_hash=key,
        catalog_hashes={"prices": key}, input_revisions=(ResultInputRevision("prices", key, key, key, key),),
        claim_level="research_observation", execution_identity_hash=key, runtime_hash=key,
        implementation_manifest_hash=key, backend_fidelity_hash=key, result_spec=spec, metric_proofs=proofs,
        tables=tuple(manifests), support_files=support,
        run=ResultRunSummary("report_fixture", key, None, key, "succeeded", "deterministic_serial",
                             "2024-01-10T00:00:00+08:00", {"simulation": "succeeded"}),
    )
    target = tmp_path / "results" / bundle.project_id / bundle.run_id / bundle.result_id
    target.parent.mkdir(parents=True)
    staging.rename(target)
    (target / "result.json").write_text(canonical_json(bundle.to_dict()), encoding="utf-8")
    (target / "COMMITTED").write_text(bundle.result_id, encoding="ascii")
    return target


@pytest.mark.parametrize("market", ["stock", "futures"])
def test_report_cli_defaults_to_formal_lean_html(tmp_path, capsys, market):
    pytest.importorskip("plotly")
    from research_pipeline.cli import main

    result = _formal_report_result(tmp_path, market)
    output = tmp_path / "report.html"
    args = ["report", "--result", str(result / "result.json"), "--output", str(output), "--format", "html", "--json"]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)["data"]["result_id"] == result.name
    html = output.read_text(encoding="utf-8")
    assert "Plotly.newPlot" in html and "plotly.js v" in html
    panel = "执行摩擦与委托终态诊断" if market == "stock" else "四桶持仓快照"
    assert panel in html


@pytest.mark.parametrize(("flags", "message"), [
    (["--max-rows", "1"], "超出声明预算"),
    (["--memory-mb", "1"], "超出声明预算"),
    (["--memory-mb", "0"], "正整数"),
    (["--request", "missing.json", "--max-rows", "100"], "互斥"),
])
def test_report_cli_validates_default_budget(tmp_path, capsys, flags, message):
    from research_pipeline.cli import main

    result = _formal_report_result(tmp_path, "stock", large_message=flags == ["--memory-mb", "1"])
    output = tmp_path / "report.html"
    assert main(["report", "--result", str(result), "--output", str(output), "--format", "html", "--json", *flags]) == 1
    assert message in json.loads(capsys.readouterr().out)["message"]
    assert not output.exists()


def test_report_cli_rejects_qlib_without_reading_holdout(tmp_path, capsys, monkeypatch):
    from research_pipeline.cli import main
    from research_pipeline.results import ResultStore

    result = _formal_report_result(tmp_path, "qlib")
    output = tmp_path / "report.html"

    def forbidden(*args, **kwargs):
        pytest.fail("缺少模型报告请求时不得读取快照表")

    monkeypatch.setattr(ResultStore, "open_snapshot", forbidden)
    assert main(["report", "--result", str(result), "--output", str(output), "--format", "html", "--json"]) == 1
    assert "必须显式提供 --request" in json.loads(capsys.readouterr().out)["message"]
    assert not output.exists()
