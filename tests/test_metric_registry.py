from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from observation_package_support import copy_observation_package
from research_pipeline.packages import (
    compile_research_package,
    load_research_package,
)
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.metric_contracts import (
    MetricContractError,
    MetricDefinition,
    MetricReachabilityProof,
    MetricRegistry,
    UnknownMetricError,
    UnreachableMetricError,
    build_mainline_metric_registry,
)
from research_pipeline.runtime.operator_registry import (
    build_mainline_operator_registry,
    compile_operator_graph_dag,
)
from research_pipeline.results import ResultTableSpec


def _result_table(
    node_id: str,
    port: str,
    artifact_type: str,
    schema_id: str,
) -> ResultTableSpec:
    return ResultTableSpec(
        f"{node_id}_metrics",
        "primary",
        node_id,
        port,
        artifact_type,
        schema_id,
        "metrics",
    )


def test_mainline_metric_definitions_are_complete_and_versioned() -> None:
    registry = build_mainline_metric_registry()
    assert registry.definitions
    for definition in registry.definitions:
        assert definition.metric_ref.endswith("@1.0.0")
        assert definition.output_schema
        assert definition.unit
        assert definition.frequency
        assert definition.annualization_policy
        assert definition.risk_free_rate_policy == "not_applicable"
        assert definition.null_policy in {"forbid", "allow_with_reason", "count_separately"}
        if definition.null_policy == "count_separately":
            assert definition.metric_ref == "factor.value_slot_count@1.0.0"
        assert definition.direction in {
            "higher_is_better",
            "lower_is_better",
            "neutral",
        }
        assert len(definition.implementation_digest) == 64
        assert definition.measurement_semantics is not None

    refs = {"data.row_count@1.0.0", "minute.row_count@1.0.0"}
    assert refs.issubset({item.metric_ref for item in registry.definitions})
    assert not any(
        item.metric_id.startswith(("factor.", "event.", "daily.", "portfolio."))
        for item in registry.definitions
    )
    proofs = registry.prove(
        ("data.row_count@1.0.0",),
        (("data", "data", "data.columnar-bundle.v1"),),
        (_result_table("data", "data", "data.columnar-bundle.v1", "data.columnar-bundle.metrics.v1"),),
    )
    assert proofs[0].producer_node_id == "data"

def test_unknown_unreachable_and_ambiguous_metrics_fail_with_stable_codes() -> None:
    registry = build_mainline_metric_registry()
    with pytest.raises(UnknownMetricError) as unknown:
        registry.prove(
            ("statistics.not_registered@1.0.0",),
            (("statistics", "statistics", "research.statistics.v1"),),
            (),
        )
    assert unknown.value.error_code == "metric_unknown"

    with pytest.raises(UnreachableMetricError) as unreachable:
        registry.prove(("data.row_count@1.0.0",), (), ())
    assert unreachable.value.error_code == "metric_unreachable"

    with pytest.raises(UnreachableMetricError, match="matches=2"):
        registry.prove(
            ("data.row_count@1.0.0",),
            (
                ("simulation_a", "simulation", "data.columnar-bundle.v1"),
                ("simulation_b", "simulation", "data.columnar-bundle.v1"),
            ),
            tuple(_result_table(node, "simulation", "data.columnar-bundle.v1",
                                "data.columnar-bundle.metrics.v1")
                  for node in ("simulation_a", "simulation_b")),
        )


def test_metric_producer_uses_declared_schema_to_exclude_diagnostic_observation() -> None:
    registry = build_mainline_metric_registry()
    artifact_type = "research.minute-observation.v1"
    proof = registry.prove(
        ("minute.row_count@1.0.0",),
        (("fund", "observation", artifact_type), ("index", "observation", artifact_type)),
        (_result_table("fund", "observation", artifact_type,
                       "research.minute-observation.metrics.v1"),
         replace(_result_table("index", "observation", artifact_type,
                               "research.minute-observation.index-diagnostic.v1"),
                 role="diagnostic")),
    )[0]
    assert proof.producer_node_id == "fund"
    assert proof.result_table_id == "fund_metrics"


def test_metric_proof_binds_the_declared_metric_schema_not_another_table() -> None:
    registry = build_mainline_metric_registry()
    producers = (("statistics", "analysis", "data.columnar-bundle.v1"),)
    wrong_table = ResultTableSpec(
        "factor_events",
        "primary",
        "statistics",
        "analysis",
        "data.columnar-bundle.v1",
        "data.columnar-bundle.events.v1",
        "analysis/events",
    )
    with pytest.raises(UnreachableMetricError, match="ResultSpec"):
        registry.prove(
            ("data.row_count@1.0.0",),
            producers,
            (wrong_table,),
        )

    metric_table = ResultTableSpec(
        "daily_metrics",
        "diagnostic",
        "statistics",
        "analysis",
        "data.columnar-bundle.v1",
        "data.columnar-bundle.metrics.v1",
        "analysis/metrics",
    )
    proof = registry.prove(
        ("data.row_count@1.0.0",),
        producers,
        (wrong_table, metric_table),
    )[0]
    assert proof.result_table_id == "daily_metrics"
    assert proof.result_schema_id == "data.columnar-bundle.metrics.v1"
    assert proof.result_path_prefix == "analysis/metrics"
    legacy = proof.to_dict()
    legacy["contract_version"] = "research-metric-reachability-v1"
    legacy["proof_digest"] = typed_canonical_hash(
        {key: value for key, value in legacy.items() if key != "proof_digest"}
    )
    with pytest.raises(MetricContractError, match="版本不受支持"):
        MetricReachabilityProof.from_dict(legacy)


def test_implementation_digest_change_invalidates_definition_and_reachability() -> None:
    original = build_mainline_metric_registry().require(
        "data.row_count@1.0.0"
    )
    changed = MetricDefinition.build(
        metric_id=original.metric_id,
        version=original.version,
        input_artifact_type=original.input_artifact_type,
        result_schema_id=original.result_schema_id,
        output_schema=original.output_schema,
        unit=original.unit,
        frequency=original.frequency,
        annualization_policy=original.annualization_policy,
        risk_free_rate_policy=original.risk_free_rate_policy,
        null_policy=original.null_policy,
        direction=original.direction,
        implementation_ref=original.implementation_ref,
        implementation_digest="f" * 64,
        measurement_semantics=original.measurement_semantics,
    )
    producer = (("simulation", "simulation", "data.columnar-bundle.v1"),)
    result_tables = (
        _result_table(
            "simulation",
            "simulation",
            "data.columnar-bundle.v1",
            original.result_schema_id,
        ),
    )
    old_proof = MetricRegistry((original,)).prove(
        (original.metric_ref,), producer, result_tables
    )[0]
    new_proof = MetricRegistry((changed,)).prove(
        (changed.metric_ref,), producer, result_tables
    )[0]
    assert changed.definition_digest != original.definition_digest
    assert new_proof.proof_digest != old_proof.proof_digest

    assert MetricReachabilityProof.from_dict(old_proof.to_dict()) == old_proof
    forged = old_proof.to_dict()
    forged["definition_digest"] = "0" * 64
    with pytest.raises(MetricContractError, match="digest 不一致"):
        MetricReachabilityProof.from_dict(forged)


def test_metric_digest_drift_changes_plan_identity_without_invalidating_dag(
    tmp_path: Path,
) -> None:
    package = load_research_package(
        copy_observation_package(tmp_path / "generic-package")
    )
    operator_registry = build_mainline_operator_registry()
    plan = compile_research_package(package, admission=operator_registry)
    original_dag = compile_operator_graph_dag(plan, operator_registry)

    metric_registry = build_mainline_metric_registry()
    original = metric_registry.require("data.row_count@1.0.0")
    changed = MetricDefinition.build(
        metric_id=original.metric_id,
        version=original.version,
        input_artifact_type=original.input_artifact_type,
        result_schema_id=original.result_schema_id,
        output_schema=original.output_schema,
        unit=original.unit,
        frequency=original.frequency,
        annualization_policy=original.annualization_policy,
        risk_free_rate_policy=original.risk_free_rate_policy,
        null_policy=original.null_policy,
        direction=original.direction,
        implementation_ref=original.implementation_ref,
        implementation_digest="f" * 64,
        measurement_semantics=original.measurement_semantics,
    )
    old_proof = next(
        item for item in plan.metric_proofs if item.metric_ref == original.metric_ref
    )
    changed_proof = MetricRegistry((changed,)).prove(
        (changed.metric_ref,),
        ((old_proof.producer_node_id, old_proof.producer_port, old_proof.artifact_type),),
        plan.result_spec.tables,
    )[0]
    changed_proofs = tuple(
        changed_proof if item.metric_ref == changed.metric_ref else item
        for item in plan.metric_proofs
    )
    changed_payload = plan.identity_payload()
    changed_payload["metric_proofs"] = [item.to_dict() for item in changed_proofs]
    changed_plan = replace(
        plan,
        metric_proofs=changed_proofs,
        plan_hash=typed_canonical_hash(changed_payload),
    )
    changed_dag = compile_operator_graph_dag(changed_plan, operator_registry)
    assert changed_plan.plan_hash != plan.plan_hash
    assert changed_proof.proof_digest != old_proof.proof_digest
    assert changed_dag.dag_id == original_dag.dag_id
    assert tuple(
        node.configuration_hash for node in changed_dag.nodes
    ) == tuple(node.configuration_hash for node in original_dag.nodes)


def test_measurement_semantics_change_invalidates_definition_identity() -> None:
    original = build_mainline_metric_registry().require("data.row_count@1.0.0")
    changed = MetricDefinition.build(
        metric_id=original.metric_id,
        version=original.version,
        input_artifact_type=original.input_artifact_type,
        result_schema_id=original.result_schema_id,
        output_schema=original.output_schema,
        unit=original.unit,
        frequency=original.frequency,
        annualization_policy=original.annualization_policy,
        risk_free_rate_policy=original.risk_free_rate_policy,
        null_policy=original.null_policy,
        direction=original.direction,
        implementation_ref=original.implementation_ref,
        implementation_digest=original.implementation_digest,
        measurement_semantics={
            **original.measurement_semantics.to_dict(),
            "aggregation": "mean_across_partitions",
        },
    )
    assert changed.definition_digest != original.definition_digest


def test_measurement_semantics_rejects_non_string_fields() -> None:
    original = build_mainline_metric_registry().require("data.row_count@1.0.0")
    with pytest.raises(MetricContractError, match="字段必须是字符串"):
        MetricDefinition.build(
            metric_id=original.metric_id,
            version=original.version,
            input_artifact_type=original.input_artifact_type,
            result_schema_id=original.result_schema_id,
            output_schema=original.output_schema,
            unit=original.unit,
            frequency=original.frequency,
            annualization_policy=original.annualization_policy,
            risk_free_rate_policy=original.risk_free_rate_policy,
            null_policy=original.null_policy,
            direction=original.direction,
            implementation_ref=original.implementation_ref,
            implementation_digest=original.implementation_digest,
            measurement_semantics={
                **original.measurement_semantics.to_dict(),
                "denominator": 1,
            },
        )


def test_legacy_v2_metric_definition_remains_readable() -> None:
    current = build_mainline_metric_registry().require("data.row_count@1.0.0")
    legacy = current.payload()
    legacy.pop("measurement_semantics")
    legacy["contract_version"] = "research-metric-definition-v2"
    legacy["definition_digest"] = typed_canonical_hash(legacy)
    loaded = MetricDefinition.from_dict(legacy)
    assert loaded.contract_version == "research-metric-definition-v2"
    assert loaded.measurement_semantics is None
