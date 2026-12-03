from __future__ import annotations

import json
from pathlib import Path

import pytest

from research_pipeline.application.research_plan import _reject_audit_query_formal_consumers
from research_pipeline.cli.main import main
from research_pipeline.packages import compile_research_package, load_research_package
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry


ROOT = Path(__file__).resolve().parents[1]
REFERENCE_ROOT = ROOT / "research_packages/references"
REFERENCE_PACKAGES = (
    "minute_stock_session", "minute_fund_index_alignment", "minute_futures_night_session",
)


@pytest.mark.parametrize(
    "package_name",
    REFERENCE_PACKAGES,
)
def test_observation_reference_packages_pass_public_lint(
    package_name: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main([
        "package",
        "lint",
        "--package",
        str(REFERENCE_ROOT / package_name),
        "--json",
    ]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "pass"
    assert payload["data"]["status"] == "linted"
    assert payload["data"]["checks"]["metrics"]["status"] == "pass"


def test_reference_packages_compile_and_jointly_cover_assets_at_one_minute() -> None:
    registry = build_mainline_operator_registry()
    intervals = set()
    assets = set()
    for name in REFERENCE_PACKAGES:
        package = load_research_package(REFERENCE_ROOT / name)
        plan = compile_research_package(package, admission=registry)
        assert plan.root_seed == package.spec_payload["root_seed"]
        assert plan.fixed_clock == package.spec_payload["fixed_clock"]
        for node in plan.recipe.nodes:
            parameters = dict(node.parameters)
            if node.operator_id == "research.bars.minute_resample":
                intervals.add(parameters["interval_minutes"])
                assets.add(parameters["asset_class"])
        for query in plan.queries:
            if query.dataset_id == "cn_index.minute_bar":
                assets.add("cn_index")
    assert intervals == {1}
    assert assets == {"cn_stock", "cn_etf", "cn_index", "cn_future"}


def test_stock_reference_archives_minute_statistics_source_facts() -> None:
    package = load_research_package(REFERENCE_ROOT / "minute_stock_session")
    plan = compile_research_package(
        package,
        admission=build_mainline_operator_registry(),
    )
    declared = {
        (table.table_id, table.schema_id, table.path_prefix)
        for table in plan.result_spec.tables
        if table.source_node_id == "statistics"
    }
    assert declared == {
        (
            "primary_statistics",
            "research.minute-statistics.v1",
            "statistics",
        ),
        (
            "minute_statistic_observations",
            "research.minute-statistics.observations.v1",
            "observations",
        ),
        (
            "minute_statistic_split_assignments",
            "research.minute-statistics.split-assignments.v1",
            "split-assignments",
        ),
    }


@pytest.mark.parametrize(
    "package_name, expected_node_ids",
    (
        ("minute_stock_session", {
            "data_plane", "scan", "bars_1m", "adjustment_snapshot",
            "bars_1m_post", "features", "labels", "statistics",
        }),
        ("minute_fund_index_alignment", {
            "data_plane", "scan_fund", "scan_index", "bars_1m",
            "adjustment_snapshot", "bars_1m_post", "features",
            "observe_fund", "benchmark_1m", "observe_index",
        }),
        ("minute_futures_night_session", {
            "scan", "bars_1m", "features", "observe_futures",
        }),
    ),
)
def test_reference_topology_has_only_required_one_minute_nodes(
    package_name: str, expected_node_ids: set[str],
) -> None:
    package = load_research_package(REFERENCE_ROOT / package_name)
    _reject_audit_query_formal_consumers(package)
    plan = compile_research_package(
        package, admission=build_mainline_operator_registry(),
    )
    nodes = {node.node_id: node for node in plan.recipe.nodes}
    assert set(nodes) == expected_node_ids | {"platform.catalog.admission"}
    for node in nodes.values():
        parameters = dict(node.parameters)
        if "interval_minutes" in parameters:
            assert parameters["interval_minutes"] == 1
    assert all(not request["request_id"].endswith("_decision")
               for request in package.spec_payload["requests"])
    result_nodes = {table.source_node_id for table in plan.result_spec.tables}
    reachable = set(result_nodes)
    pending = list(result_nodes)
    while pending:
        for binding in nodes[pending.pop()].inputs:
            if binding.source_node_id not in reachable:
                reachable.add(binding.source_node_id)
                pending.append(binding.source_node_id)
    assert reachable - {"platform.catalog.admission"} == expected_node_ids


@pytest.mark.parametrize(
    "package_name", ("minute_fund_index_alignment", "minute_futures_night_session"),
)
def test_reference_feature_window_preserves_thirty_trading_minutes(
    package_name: str,
) -> None:
    package = load_research_package(REFERENCE_ROOT / package_name)
    nodes = {node["node_id"]: node for node in package.spec_payload["graph"]["nodes"]}
    parameters = nodes["features"]["parameters"]
    assert parameters["lookback_bars"] * parameters["interval_minutes"] == 30
    assert parameters["warmup_bars"] == 30
    assert parameters["gap_policy"] == "reset"
    assert parameters["cross_session"] is False
    feature_table = next(table for table in package.spec_payload["result"]["tables"]
                         if table["table_id"] == "minute_features")
    assert feature_table["source_node_id"] == "features"
    assert feature_table["source_port"] == "features"


def test_index_audit_branch_stays_outside_research_features() -> None:
    package = load_research_package(REFERENCE_ROOT / "minute_fund_index_alignment")
    spec = package.spec_payload
    index = next(request for request in spec["requests"]
                 if request["request_id"] == "index_minute")
    assert index["purpose"] == "audit"
    nodes = {node["node_id"]: node for node in spec["graph"]["nodes"]}
    assert nodes["benchmark_1m"]["inputs"][0]["source_node_id"] == "scan_index"
    assert nodes["features"]["inputs"][0]["source_node_id"] == "bars_1m_post"
    assert nodes["observe_index"]["operator_id"] == "research.observation.minute-bars"
    assert nodes["observe_index"]["parameters"]["request_id"] == "index_minute"
    assert {node["node_id"] for node in nodes.values()
            if any(binding["source_node_id"] == "benchmark_1m"
                   for binding in node["inputs"])} == {"observe_index"}


@pytest.mark.parametrize("package_name", REFERENCE_PACKAGES)
def test_reference_result_tables_do_not_select_raw_minute_references(package_name: str) -> None:
    package = load_research_package(REFERENCE_ROOT / package_name)
    nodes = {node["node_id"]: node for node in package.spec_payload["graph"]["nodes"]}
    for table in package.spec_payload["result"]["tables"]:
        assert nodes[table["source_node_id"]]["operator_id"] not in {
            "data.minute.scan", "research.bars.minute_resample",
        }
    if package_name == "minute_fund_index_alignment":
        tables = {table["table_id"]: table for table in package.spec_payload["result"]["tables"]}
        assert tables["fund_observation"]["role"] == "primary"
        assert tables["index_observation"]["role"] == "diagnostic"
        assert tables["index_observation"]["source_node_id"] == "observe_index"
