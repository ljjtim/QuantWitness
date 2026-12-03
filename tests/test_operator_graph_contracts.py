from __future__ import annotations

from collections.abc import Mapping

import pytest

from research_pipeline.application.research_plan_store import (
    _formal_input_lineage,
)
from research_pipeline.extensions import (
    InputBinding,
    OperatorContractError,
    OperatorGraphRecipe,
    OperatorNodeRecipe,
    OperatorSpec,
    ParameterSpec,
    ParameterType,
    PortSpec,
    RegisteredOperatorBinding,
    StrategyRole,
    StrategySelection,
    StrategySpec,
    TrustedOperatorRegistry,
)
from research_pipeline.packages import (
    LocalizationDecision,
    MetricContract,
    OPERATOR_GRAPH_BUILDER_ID,
    OPERATOR_GRAPH_PACKAGE_VERSION,
    PackageClaimContract,
    PackageSource,
    ResearchPackage,
)
from research_pipeline.results import ResultSpec, ResultTableSpec


PARAMETER_AXES = {
    "margin": ("only_fin", "include_fin", "exclude_fin"),
    "board_pool": ("main", "gem", "star", "main_gem", "main_star", "all_sh_sz"),
    "holdings": (5, 10, 15, 20, 25, 30, 40, 50, 70, 100),
    "rebalance": ("step_1", "step_2", "step_3", "step_4", "weekday_1", "weekday_2", "weekday_3", "weekday_4", "weekday_5", "month_1", "month_10", "month_last", "step_20", "step_60"),
    "cap_metric": ("total", "circulating"),
}


RESOURCE = {
    "memory_bytes": 256 * 1024 * 1024,
    "cpu_slots": 1,
    "temp_bytes": 32 * 1024 * 1024,
    "wall_seconds": 30,
}


def _parameter(name: str, value_type: ParameterType) -> ParameterSpec:
    return ParameterSpec(name, value_type)


def test_parameter_schema_distinguishes_empty_and_nonempty_string_lists() -> None:
    bond_codes = ParameterSpec("optional_codes", ParameterType.STRING_LIST_ALLOW_EMPTY)
    equity_codes = ParameterSpec("other_optional_codes", ParameterType.STRING_LIST_ALLOW_EMPTY)
    instrument_codes = ParameterSpec("required_codes", ParameterType.STRING_LIST)

    assert bond_codes.value_type is ParameterType.STRING_LIST_ALLOW_EMPTY
    assert equity_codes.value_type is ParameterType.STRING_LIST_ALLOW_EMPTY
    assert instrument_codes.value_type is ParameterType.STRING_LIST
    assert ParameterSpec.from_dict(bond_codes.to_dict()) == bond_codes
    assert bond_codes.validate([]) == ()
    assert equity_codes.validate(["510300.XSHG"]) == ("510300.XSHG",)
    with pytest.raises(OperatorContractError, match="非空列表"):
        instrument_codes.validate([])


def _strategy(
    role: StrategyRole,
    strategy_id: str,
    parameters: tuple[ParameterSpec, ...],
    char: str,
) -> StrategySpec:
    return StrategySpec.build(
        role=role,
        strategy_id=strategy_id,
        strategy_version="1.0.0",
        parameters=parameters,
        code_hash=char * 64,
        pit_capabilities=("pit.as_of.v1",),
    )


def _registry() -> TrustedOperatorRegistry:
    panel = OperatorSpec.build(
        operator_id="research.panel.cross_sectional",
        operator_version="1.0.0",
        input_ports=(),
        output_ports=(PortSpec("panel", "research.cross_sectional_panel.v1"),),
        parameters=(
            _parameter("feature_fields", ParameterType.STRING_LIST),
            _parameter("lookback_sessions", ParameterType.INTEGER),
        ),
        strategy_roles=(StrategyRole.SCHEDULE, StrategyRole.UNIVERSE, StrategyRole.RANKING),
        resource_profile=RESOURCE,
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash="a" * 64,
        pit_capabilities=("pit.as_of.v1", "pit.source_revision.v1"),
    )
    targets = OperatorSpec.build(
        operator_id="research.targets.parameter_grid",
        operator_version="1.0.0",
        input_ports=(PortSpec("panel", "research.cross_sectional_panel.v1"),),
        output_ports=(PortSpec("targets", "research.target_holdings.v1"),),
        parameters=(
            _parameter("board_pool_axis", ParameterType.STRING_LIST),
            _parameter("cap_metric_axis", ParameterType.STRING_LIST),
            _parameter("holdings_axis", ParameterType.INTEGER_LIST),
            _parameter("margin_axis", ParameterType.STRING_LIST),
            _parameter("rebalance_axis", ParameterType.STRING_LIST),
        ),
        strategy_roles=(StrategyRole.SELECTION, StrategyRole.WEIGHTING, StrategyRole.TRADABILITY),
        resource_profile=RESOURCE,
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash="b" * 64,
        pit_capabilities=("pit.as_of.v1",),
    )
    strategies = (
        _strategy(StrategyRole.RANKING, "ranking.stable_ascending", (), "c"),
        _strategy(StrategyRole.SCHEDULE, "schedule.frozen_sessions", (), "d"),
        _strategy(StrategyRole.SELECTION, "selection.top_n", (), "e"),
        _strategy(StrategyRole.TRADABILITY, "tradability.preopen", (), "f"),
        _strategy(StrategyRole.UNIVERSE, "universe.pit_filtered", (), "1"),
        _strategy(
            StrategyRole.WEIGHTING,
            "weighting.fixed_denominator_equal",
            (_parameter("underfilled_policy", ParameterType.STRING),),
            "2",
        ),
    )
    bindings = (
        RegisteredOperatorBinding(panel.operator_id, panel.operator_version, panel.code_hash, object()),
        RegisteredOperatorBinding(targets.operator_id, targets.operator_version, targets.code_hash, object()),
    )
    return TrustedOperatorRegistry(operators=(panel, targets), strategies=strategies, bindings=bindings)


def _strategy_selection(role: StrategyRole, strategy_id: str, parameters=None) -> StrategySelection:
    return StrategySelection(role, strategy_id, "1.0.0", parameters or {})


def _plain(value):
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


def _recipe(*, target_operator_version: str = "1.0.0") -> OperatorGraphRecipe:
    panel = OperatorNodeRecipe(
        "panel",
        "research.panel.cross_sectional",
        "1.0.0",
        (),
        {"feature_fields": ["market_cap", "total_return"], "lookback_sessions": 250},
        tuple(sorted((
            _strategy_selection(StrategyRole.SCHEDULE, "schedule.frozen_sessions"),
            _strategy_selection(StrategyRole.UNIVERSE, "universe.pit_filtered"),
            _strategy_selection(StrategyRole.RANKING, "ranking.stable_ascending"),
        ), key=lambda item: item.role.value)),
    )
    targets = OperatorNodeRecipe(
        "targets",
        "research.targets.parameter_grid",
        target_operator_version,
        (InputBinding("panel", "panel", "panel"),),
        {
            "margin_axis": list(PARAMETER_AXES["margin"]),
            "board_pool_axis": list(PARAMETER_AXES["board_pool"]),
            "holdings_axis": list(PARAMETER_AXES["holdings"]),
            "rebalance_axis": list(PARAMETER_AXES["rebalance"]),
            "cap_metric_axis": list(PARAMETER_AXES["cap_metric"]),
        },
        tuple(sorted((
            _strategy_selection(StrategyRole.SELECTION, "selection.top_n"),
            _strategy_selection(
                StrategyRole.WEIGHTING,
                "weighting.fixed_denominator_equal",
                {"underfilled_policy": "keep_one_over_n"},
            ),
            _strategy_selection(StrategyRole.TRADABILITY, "tradability.preopen"),
        ), key=lambda item: item.role.value)),
    )
    return OperatorGraphRecipe.build(graph_id="research.parameter_grid", nodes=(panel, targets))


def _package(recipe: OperatorGraphRecipe) -> ResearchPackage:
    source = PackageSource(
        "method.operator_graph",
        "method",
        "通用算子图合同",
        "https://example.com/operator-graph",
        "2026-07-15",
        "3" * 64,
        "internal",
        "available",
    )
    localization = LocalizationDecision(
        "local.cn",
        "研究需要本地市场规则",
        "cn_stock",
        "使用已注册中国市场策略",
        (source.source_id,),
        "adopted",
        "none",
    )
    metric = MetricContract.build(
        contract_id="metric.operator_graph",
        version="1.0.0",
        metrics=("portfolio.target_count@1.0.0",),
        semantics={"portfolio.target_count@1.0.0": "参数网格中实际生成的目标组合数量"},
    )
    claim = PackageClaimContract.build(
        allowed_claim_levels=("research_observation",),
        max_claim_level="research_observation",
    )
    return ResearchPackage.build(
        package_slug="generic_parameter_grid",
        display_name="通用参数网格",
        package_version="1.0.0",
        builder_id=OPERATOR_GRAPH_BUILDER_ID,
        sources=(source,),
        localizations=(localization,),
        metric_contract=metric,
        claim_contract=claim,
        spec_payload={
            "contract_version": OPERATOR_GRAPH_PACKAGE_VERSION,
            "research_id": "research.generic_parameter_grid",
            "as_of": "2026-07-15",
            "requests": [{
                "request_id": "daily_bar",
                "dataset_id": "cn_equity.daily_bar",
                "dataset_version": 1,
                "field_ids": ["date", "code", "close"],
                "purpose": "feature",
                "time_range": {"start": "2026-07-01", "end": "2026-07-15"},
                "universe": {"instruments": ["000001.XSHE"], "snapshot_id": None},
                "filters": [],
                "sort": [
                    {"field_id": "date", "descending": False},
                    {"field_id": "code", "descending": False},
                ],
                "budget": {"max_rows": 20, "max_bytes": 4096, "batch_size": 10},
                "adjustment": "unadjusted",
                "limit": None,
            }],
            "root_seed": 20260715,
            "fixed_clock": "2026-07-16T00:00:00+08:00",
            "result": {
                "contract_version": "research-result-spec-v1",
                "tables": [{
                    "table_id": "primary_target_metrics",
                    "role": "primary",
                    "source_node_id": "targets",
                    "source_port": "targets",
                    "artifact_type": "research.target_holdings.v1",
                    "schema_id": "research.target-holdings.metrics.v1",
                    "path_prefix": "targets/metrics",
                }],
            },
            "graph": recipe.payload(),
        },
    )


def test_formal_input_lineage_uses_explicit_data_producer_requests() -> None:
    recipe = OperatorGraphRecipe.build(
        graph_id="research.explicit_data_input_lineage",
        nodes=(
            OperatorNodeRecipe(
                "scan_formal",
                "data.minute.scan",
                "1.0.0",
                (),
                {"request_ids": ("formal_request",)},
                (),
            ),
            OperatorNodeRecipe(
                "scan_diagnostic",
                "data.minute.scan",
                "1.0.0",
                (),
                {"request_ids": ("diagnostic_request",)},
                (),
            ),
            OperatorNodeRecipe(
                "formal",
                "research.observation.minute-bars",
                "1.0.0",
                (InputBinding("bars", "scan_formal", "minute_1m"),),
                {},
                (),
            ),
            OperatorNodeRecipe(
                "diagnostic",
                "research.observation.minute-bars",
                "1.0.0",
                (InputBinding("bars", "scan_diagnostic", "minute_1m"),),
                {},
                (),
            ),
        ),
    )
    result_spec = ResultSpec.build((
        ResultTableSpec(
            "formal",
            "primary",
            "formal",
            "observation",
            "research.minute-observation.v1",
            "research.minute-observation.diagnostic.v1",
            "observation",
        ),
        ResultTableSpec(
            "diagnostic",
            "diagnostic",
            "diagnostic",
            "observation",
            "research.minute-observation.v1",
            "research.minute-observation.metrics.v1",
            "observation",
        ),
    ))

    ancestors, request_ids = _formal_input_lineage(
        recipe=recipe,
        result_spec=result_spec,
        admitted_request_ids=frozenset({
            "formal_request",
            "diagnostic_request",
        }),
    )

    assert ancestors == ("formal", "scan_formal")
    assert request_ids == ("formal_request",)
