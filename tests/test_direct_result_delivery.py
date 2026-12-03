"""Result 直接报告、开发指标读取、比较与导出的交付行为。"""
from dataclasses import replace
import json
from pathlib import Path

import pytest

from research_pipeline.platform import canonical_json
from research_pipeline.platform.immutable_files import remove_tree
from research_pipeline.results import (
    ResultAssembler, ResultBundle, ResultContext, ResultContractError, ResultStore,
    build_result_report, compare_results, export_result, load_result_context, render_result_report,
)
from test_result_bundle import (
    HASH_A, HASH_B, HASH_C, HASH_D, _data_reference, _finalize, _proof, _runtime_fixture, _spec,
)


def test_result_v4_delivers_without_validity_or_verifier(tmp_path):
    run_root, result_root, _, bundle, directory, _ = _finalize(tmp_path)
    payload = bundle.to_dict()
    assert payload["contract_version"] == "research-result-v4"
    assert "verification" not in payload
    assert payload["run"]["status"] == "succeeded"
    assert bundle.support_files == ()
    assert not (directory / "verifiers").exists()
    remove_tree(run_root)
    context = load_result_context(directory)
    assert isinstance(context, ResultContext)
    assert not hasattr(context, "verification")
    assert context.metrics[0].value == 1.25
    assert context.claim_level == bundle.claim_level == "research_observation"
    assert ResultBundle.from_dict(payload) == bundle
    assert ResultStore(result_root, create=False).verify(directory) == bundle


def test_report_preserves_declared_claim_when_inputs_allow_more(tmp_path):
    run_root, result_root, _ = _runtime_fixture(tmp_path)
    bundle, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "tradable_simulation"},
    )
    context = load_result_context(directory / "result.json", result_store=result_root)
    assert context.claim_level == "research_observation"
    report = build_result_report(context).to_dict()
    assert report["claim_level"] == "research_observation"
    assert report["run"]["status"] == "succeeded"
    assert "verification_status" not in report
    markdown = render_result_report(context)
    assert "1.25 rows" in markdown and "research_observation" in markdown
    assert "独立验证" not in markdown


def test_final_result_does_not_promote_claim_above_input_ceiling(tmp_path):
    _, _, _, bundle, _, _ = _finalize(tmp_path)
    with pytest.raises(ResultContractError, match="结论"):
        replace(bundle, claim_level="tradable_simulation")


def test_direct_comparison_uses_formal_values_and_rejects_different_windows(tmp_path):
    _, _, _, _, directory, _ = _finalize(tmp_path)
    context = load_result_context(directory)
    comparison = compare_results(context, context)
    assert comparison.comparable
    assert comparison.metric_comparisons[0]["delta"] == 0
    changed_metric = replace(context.metrics[0], sample_end="2026-07-01")
    changed = replace(context, metrics=(changed_metric,))
    comparison = compare_results(context, changed)
    assert not comparison.comparable
    assert comparison.metric_comparisons == ()


def test_export_and_reopen_result_without_run_or_verification(tmp_path):
    run_root, _, _, bundle, directory, _ = _finalize(tmp_path)
    context = load_result_context(directory)
    exported = export_result(context, tmp_path / "portable")
    remove_tree(run_root)
    remove_tree(directory)
    reopened = load_result_context(exported)
    assert reopened.snapshot.bundle == bundle
    assert reopened.metrics == context.metrics
    with pytest.raises(ResultContractError, match="不存在"):
        export_result(reopened, tmp_path / "portable")


def test_report_uses_sealed_cost_assumption(tmp_path):
    run_root, result_root, _ = _runtime_fixture(tmp_path)
    assumption = {"assumption_id": "research.fixture", "commission_ppm": 300}
    _, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "research_observation"},
        research_cost_assumption=assumption,
    )
    context = load_result_context(directory)
    assert dict(context.research_cost_assumption) == assumption
    assert json.loads(canonical_json(build_result_report(context).to_dict()))["research_cost_assumption"] == assumption


def test_loader_rejects_unknown_additional_table(tmp_path):
    _, _, _, _, directory, _ = _finalize(tmp_path)
    with pytest.raises(ResultContractError, match="请求的表"):
        load_result_context(directory, additional_table_ids=("unknown",))


def test_result_preserves_runtime_limitations(tmp_path):
    run_root, result_root, _ = _runtime_fixture(tmp_path)
    record_path = run_root / "operator-dag-run.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["completion_metadata"]["limitations"] = ["bar_level_research_only"]
    record_path.write_text(canonical_json(record), encoding="utf-8")
    _, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "tradable_simulation"},
    )
    context = load_result_context(directory)
    assert context.limitations == ("bar_level_research_only",)
    assert "bar_level_research_only" in render_result_report(context)


def test_cost_assumption_renders_cleanly_and_blocks_mismatched_comparison(tmp_path):
    run_a, store_a, _ = _runtime_fixture(tmp_path / "a")
    run_b, store_b, _ = _runtime_fixture(tmp_path / "b")
    zero_cost = {"contract_version": "research-cost-assumption-v1", "scenarios": [{"scenario_id": "zero", "open_rate": 0.0}]}
    fee_cost = {"contract_version": "research-cost-assumption-v1", "scenarios": [{"scenario_id": "with_fee", "open_rate": 0.0005}]}
    _, dir_a, _ = ResultAssembler(store_a).finalize(
        run_root=run_a, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "research_observation"},
        research_cost_assumption=zero_cost,
    )
    _, dir_b, _ = ResultAssembler(store_b).finalize(
        run_root=run_b, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "research_observation"},
        research_cost_assumption=fee_cost,
    )
    ctx_a, ctx_b = load_result_context(dir_a), load_result_context(dir_b)
    markdown = render_result_report(ctx_b)
    assert "## 研究费用假设" in markdown
    assert "- 情景 1：open_rate=0.0005, scenario_id=with_fee" in markdown
    comparison = compare_results(ctx_a, ctx_b)
    assert not comparison.comparable
    assert comparison.reason_codes == ("comparison.cost_assumption_mismatch",)


def test_execution_cost_file_does_not_alter_result_id_and_survives_export(tmp_path):
    run_root, result_root, _ = _runtime_fixture(tmp_path / "timed")
    (run_root / "run-timing.json").write_text(json.dumps({"dag_seconds": 12.34}), encoding="utf-8")
    bundle_timed, dir_timed, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "tradable_simulation"},
    )
    run_plain, store_plain, _ = _runtime_fixture(tmp_path / "plain")
    bundle_plain, _, _ = ResultAssembler(store_plain).finalize(
        run_root=run_plain, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "tradable_simulation"},
    )
    assert bundle_timed.result_id == bundle_plain.result_id
    cost_payload = json.loads((dir_timed / "execution-cost.json").read_text(encoding="utf-8"))
    assert cost_payload["phase_timings"] == {"dag_seconds": 12.34}
    assert "statistics" in cost_payload["nodes"]
    exported = export_result(load_result_context(dir_timed), tmp_path / "exported")
    assert (exported / "execution-cost.json").is_file()
    (exported / "execution-cost.json").write_text("[]", encoding="utf-8")
    with pytest.raises(ResultContractError, match="执行成本"):
        load_result_context(exported)


def test_package_cost_assumption_explicit_and_lean_projection(tmp_path):
    from types import MappingProxyType, SimpleNamespace
    from datetime import datetime, timezone
    from research_pipeline.packages.models import ResearchPackageError
    from research_pipeline.packages.operator_graph import _resolve_package_cost_assumption
    from research_pipeline.packages.plan_contracts import OperatorGraphPlan
    from research_pipeline.platform.operator_contracts import OperatorGraphRecipe

    recipe = SimpleNamespace(nodes=(SimpleNamespace(node_id="strategy", parameters={
        "execution_backend": "lean", "execution_model": "lean_next_session_open_v1",
        "initial_cash_units": 1000000, "slippage_bps": 5, "slippage_ticks": 0,
        "participation_ppm": 1000000, "rule_bundle_hash": HASH_A,
        "minute_scope": {"rules_hash": HASH_B},
    }),))
    projected = _resolve_package_cost_assumption(None, recipe)
    assert projected["source"] == "lean_strategy_projection"
    assert projected["strategies"][0]["slippage_bps"] == 5
    assert projected["strategies"][0]["minute_scope_rules_hash"] == HASH_B
    with pytest.raises(ResearchPackageError, match="scenarios"):
        _resolve_package_cost_assumption({"scenarios": ["bad"]}, recipe)

    frozen_nested = MappingProxyType({
        "contract_version": "research-cost-assumption-v1",
        "scenarios": (MappingProxyType({"scenario_id": "s1", "open_rate": 0.001}),),
    })
    resolved_frozen = _resolve_package_cost_assumption(frozen_nested, recipe)
    assert resolved_frozen == {
        "contract_version": "research-cost-assumption-v1",
        "scenarios": [{"open_rate": 0.001, "scenario_id": "s1"}],
    }
    plan = OperatorGraphPlan.build(
        research_id="pkg",
        package_hash=HASH_B,
        request_ids=("prices",),
        queries=(SimpleNamespace(
            universe="000001.XSHE",
            to_dict=lambda: {"request_id": "prices", "dataset_id": "d", "universe": ["000001.XSHE"]},
        ),),
        recipe=SimpleNamespace(recipe_hash=HASH_A, to_dict=lambda: {"graph_id": "g"}),
        topological_order=(),
        registry_hash=HASH_A,
        admission_hash=HASH_C,
        result_spec=_spec(),
        metric_proofs=(_proof(),),
        root_seed=7,
        fixed_clock=datetime(2026, 1, 2, tzinfo=timezone.utc).isoformat(),
        research_cost_assumption=frozen_nested,
    )
    assert plan.payload()["research_cost_assumption"] == resolved_frozen
    run_root, store_root, _ = _runtime_fixture(tmp_path)
    frozen_bundle, _, _ = ResultAssembler(store_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B,
        plan_hash=HASH_C, result_spec=_spec(), catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "research_observation"},
        research_cost_assumption=frozen_nested,
    )
    assert dict(frozen_bundle.research_cost_assumption) == resolved_frozen
