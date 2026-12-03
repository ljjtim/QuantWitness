from __future__ import annotations
from dataclasses import replace
import pytest
from research_pipeline.results import compare_results, load_result_context
from research_pipeline.packages import MetricContract, PackageClaimContract, ResearchPackage, ResearchPackageError, compare_research_package_results
from research_pipeline.platform import typed_canonical_hash
from test_generic_lifecycle import _run_to_result
from test_mainline_research_package import _package_for_current_result

def _context_for_plan(tmp_path, project_id, package, plan):
    (_, _, result_store, _, result_directory, _) = _run_to_result(tmp_path, project_id, package_hash=package.package_hash, plan_hash=plan.plan_hash)
    return load_result_context(result_directory, result_store=result_store)

def _plan_with_seed(plan, root_seed):
    payload = plan.identity_payload()
    payload['root_seed'] = root_seed
    return replace(plan, root_seed=root_seed, plan_hash=typed_canonical_hash(payload))

def _context_with_metric(context, **changes):
    metric = context.metrics[0]
    return replace(context, metrics=(replace(metric, **changes),))

def _context_with_claim_fact(context, **changes):
    return replace(context, **changes)

def test_different_plans_with_same_metric_contract_are_comparable(tmp_path) -> None:
    from test_result_bundle import _finalize

    (package, left_plan) = _package_for_current_result(tmp_path / 'package')
    right_plan = _plan_with_seed(left_plan, left_plan.root_seed + 1)
    assert right_plan.plan_hash != left_plan.plan_hash
    assert right_plan.root_seed == left_plan.root_seed + 1
    assert right_plan.recipe.recipe_hash == left_plan.recipe.recipe_hash
    contexts = []
    for name, plan in (('compare.left', left_plan), ('compare.right', right_plan)):
        _, result_store, _, _, result_directory, _ = _finalize(
            tmp_path / name,
            package_hash=package.package_hash,
            plan_hash=plan.plan_hash,
            result_spec=plan.result_spec,
            metric_proofs=plan.metric_proofs,
        )
        context = load_result_context(result_directory, result_store=result_store)
        assert context.snapshot.bundle.plan_hash == plan.plan_hash
        assert context.snapshot.bundle.metric_proofs == plan.metric_proofs
        assert context.snapshot.bundle.result_spec == plan.result_spec
        contexts.append(context)
    left, right = contexts
    comparison = compare_research_package_results(package, left_plan, left, right, right_plan=right_plan)
    assert comparison.comparable is True
    assert comparison.comparison_scope == 'package_contract_and_metric_facts'
    assert comparison.reason_codes == ()
    assert len(comparison.metric_comparisons) == 1
    with pytest.raises(ResearchPackageError, match='Result plan 与 ResearchPackage 不一致'):
        compare_research_package_results(package, left_plan, left, right, right_plan=left_plan)

@pytest.mark.parametrize(('right_context', 'reason_code'), ((lambda context: _context_with_metric(context, unit='basis_points'), 'comparison.metric_unit_mismatch'), (lambda context: _context_with_metric(context, sample_start='2026-02-01'), 'comparison.metric_sample_start_mismatch'), (lambda context: _context_with_metric(context, sample_size=119), 'comparison.metric_sample_size_mismatch'), (lambda context: _context_with_claim_fact(context, claim_level='portfolio_simulation_candidate'), 'comparison.claim_level_mismatch')))
def test_direct_comparison_rejects_unit_window_sample_and_claim_fact_mismatch(tmp_path, right_context, reason_code) -> None:
    (package, plan) = _package_for_current_result(tmp_path / 'package')
    left = _context_for_plan(tmp_path, 'facts.left', package, plan)
    comparison = compare_results(left, right_context(left))
    assert comparison.comparable is False
    assert comparison.reason_codes == (reason_code,)
    assert comparison.metric_comparisons == ()

def test_package_comparison_rejects_metric_or_claim_contract_mismatch(tmp_path) -> None:
    (package, plan) = _package_for_current_result(tmp_path / 'package')
    context = _context_for_plan(tmp_path, 'contract.left', package, plan)
    metric_ref = package.metric_contract.metrics[0]
    different_metric_contract = MetricContract.build(contract_id=package.metric_contract.contract_id, version=package.metric_contract.version, metrics=package.metric_contract.metrics, semantics={metric_ref: '不同的包级指标语义'})
    different_metric_package = ResearchPackage.build(package_slug=package.package_slug, display_name=package.display_name, package_version=package.package_version, builder_id=package.builder_id, sources=package.sources, localizations=package.localizations, metric_contract=different_metric_contract, claim_contract=package.claim_contract, spec_payload=package.spec_payload)
    with pytest.raises(ResearchPackageError, match='metric 合同不同'):
        compare_research_package_results(package, plan, context, context, right_package=different_metric_package, right_plan=plan)
    different_claim_contract = PackageClaimContract.build(allowed_claim_levels=('research_observation', 'portfolio_simulation_candidate'), max_claim_level='portfolio_simulation_candidate')
    different_claim_package = ResearchPackage.build(package_slug=package.package_slug, display_name=package.display_name, package_version=package.package_version, builder_id=package.builder_id, sources=package.sources, localizations=tuple((replace(item, status='adopted', claim_effect='none') for item in package.localizations)), metric_contract=package.metric_contract, claim_contract=different_claim_contract, spec_payload=package.spec_payload)
    with pytest.raises(ResearchPackageError, match='claim 合同不同'):
        compare_research_package_results(package, plan, context, context, right_package=different_claim_package, right_plan=plan)

def test_direct_comparison_reports_metric_fact_scope_and_delta_context(tmp_path) -> None:
    (package, plan) = _package_for_current_result(tmp_path / 'package')
    left = _context_for_plan(tmp_path, 'delta.left', package, plan)
    right = _context_with_metric(left, value=1.25)
    comparison = compare_results(left, right)
    assert comparison.comparable is True
    assert comparison.comparison_scope == 'formal_metric_facts'
    metric = comparison.metric_comparisons[0]
    assert metric['metric_ref'] == 'data.row_count@1.0.0'
    assert metric['unit'] == 'rows'
    assert (metric['sample_start'], metric['sample_end'], metric['sample_size']) == ('2026-01-01', '2026-06-30', 120)
    assert (metric['left_value'], metric['right_value'], metric['delta']) == (1.0, 1.25, 0.25)

def test_self_compare_and_same_plan_rerun_remain_comparable(tmp_path) -> None:
    (package, plan) = _package_for_current_result(tmp_path / 'package')
    left = _context_for_plan(tmp_path, 'rerun.left', package, plan)
    right = _context_for_plan(tmp_path, 'rerun.right', package, plan)
    self_comparison = compare_results(left, left)
    rerun_comparison = compare_results(left, right)
    assert self_comparison.comparable and (self_comparison.left_result_id == self_comparison.right_result_id)
    assert rerun_comparison.comparable and (not (rerun_comparison.left_result_id == rerun_comparison.right_result_id))
