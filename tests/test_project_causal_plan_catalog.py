from synthetic_catalog_fixture import load_synthetic_compiled_catalog
"""正式计划封存日期来源Catalog，恢复沿用原合同且不访问数据库。"""
from copy import deepcopy
from dataclasses import replace
import json
from types import SimpleNamespace

import pytest
import yaml

from research_pipeline.application.research_plan_store import (
    PLAN_MANIFEST, load_operator_graph_research_plan, publish_operator_graph_research_plan,
)
from research_pipeline.catalog import CompiledCatalog
from research_pipeline.extensions import build_admitted_operator_registry
from research_pipeline.packages import compile_research_package, load_research_package
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry, compile_operator_graph_dag
from observation_package_support import copy_observation_package
from test_data_plane_provider_contract import _data_plane_execution_budget, _execution_estimate
from test_generic_run_admission import _admit_query
from test_project_causal_daily import _daily, _daily_admitted
from test_project_causal_package import _research_semantics
from test_project_causal_session_open import _catalog_source
from test_project_operator_causal_outputs import _registry


RULE_DATASETS = {
    'session_open': 'cn_equity.session_open_state',
    'business_effective_date': 'cn_universe.st_status',
    'next_session_open_following_publication_date': 'cn_finance.profit_forecast_event',
}


@pytest.fixture(scope='module')
def plan_cases(tmp_path_factory):
    """复用正式bundle与包编译，仅构造已准入查询，不打开数据源。"""
    root = tmp_path_factory.mktemp('causal-plan-catalog')
    catalog = load_synthetic_compiled_catalog()
    project_id = 'causal-plan-catalog-fixture'
    bundles = tuple(_registry(root/kind, kind, project_id=project_id, return_bundle=True)
                    for kind in ('feature', 'label'))
    registry = build_admitted_operator_registry(bundles, builtin_registry=build_mainline_operator_registry(),
                                                expected_project_id=project_id)
    cases = {}
    for rule in (*RULE_DATASETS, 'next_session_open'):
        package_root = copy_observation_package(root/rule/'package')
        spec_path = package_root/'spec/research.yaml'
        spec = yaml.safe_load(spec_path.read_text(encoding='utf-8'))
        spec.update(as_of='2024-02-29', fixed_clock='2024-03-01T00:00:00+08:00',
                    research_semantics=_research_semantics().to_dict())
        if rule == 'next_session_open':
            declaration, base = _daily(), _daily_admitted()
        else:
            declaration, base = _catalog_source(catalog, RULE_DATASETS[rule], rule)
            if rule == 'next_session_open_following_publication_date':
                from research_pipeline.data_plane.temporal import VisibilityFilter
                base = replace(base, temporal_selection=replace(base.temporal_selection,
                    visibility_filter=VisibilityFilter(base.event_time_field, False)))
        event = base.event_time_field
        fields = list(base.query.field_ids)
        for kind in ('feature', 'label'):
            request_id = 'causal_' + kind
            causal = deepcopy(declaration)
            causal.update(kind=kind, output_port='out',
                          key_columns=['event_id'] if kind == 'feature' else ['event_id', 'relative_session'])
            causal['work_items'][0]['key_rows'] = [['opening']] if kind == 'feature' else [['opening', 1]]
            causal['sources'][0]['request_id'] = request_id
            if kind == 'label':
                causal['work_items'][0].update(window_start='2024-01-08T09:30:00+08:00',
                                              window_end='2024-01-09T15:00:00+08:00')
            spec['requests'].append(dict(request_id=request_id, dataset_id=base.query.dataset_id,
                dataset_version=base.query.dataset_version, field_ids=fields, purpose=kind,
                time_range=dict(start='2024-01-04', end='2024-01-09'),
                universe=dict(instruments=['000001.XSHE'], snapshot_id=None), filters=[],
                sort=[dict(field_id=event, descending=False)],
                budget=dict(max_rows=100, max_bytes=100000, batch_size=100), adjustment='unadjusted', limit=None))
            node_id = 'project_causal_' + kind
            spec['graph']['nodes'].append(dict(node_id=node_id, operator_id='research.test.causal-'+kind,
                operator_version='1.0.0', inputs=[dict(input_port='bars', source_node_id='data_plane', source_output_port='data')],
                parameters=dict(causal_plan=causal), strategies=[]))
            spec['result']['tables'].append(dict(table_id=node_id, role='diagnostic', source_node_id=node_id,
                source_port='out', artifact_type='research.feature-set.v1' if kind == 'feature' else 'research.label.v1',
                schema_id='research.test.causal-'+kind+'.v1', path_prefix=kind))
        spec_path.write_text(yaml.safe_dump(spec, allow_unicode=True, sort_keys=False), encoding='utf-8')
        package = load_research_package(package_root)
        plan = compile_research_package(package, admission=registry)
        admitted = {}
        for request_id, query in zip(plan.request_ids, plan.queries, strict=True):
            if request_id.startswith('causal_'):
                # 来源fixture只提供时间合同；正式序列化字段与实际投影闭合。
                admitted[request_id] = replace(base, query=query, catalog_hash=catalog.catalog_hash,
                    field_nullables=tuple((field, False) for field in query.field_ids),
                    instrument_field=next((field for field in fields if field.endswith('_code')), fields[0]),
                    primary_key=(event,))
            else:
                admitted[request_id] = replace(_admit_query(query), catalog_hash=catalog.catalog_hash)
        budget = _data_plane_execution_budget(plan, registry)
        estimates = {key: _execution_estimate(value, budget) for key, value in admitted.items()}
        plan = compile_research_package(package, admission=registry, platform_admission=dict(
            catalog_hash=catalog.catalog_hash, pit_contract_hash='6'*64, drift_proof_hash='7'*64,
            execution_estimates_hash=typed_canonical_hash({key: value.to_dict() for key, value in sorted(estimates.items())})))
        kwargs = dict(package_id=package.package_id, plan=plan,
            research_identity=package.research_identity_payload(plan_hash=plan.plan_hash),
            metric_contract={'contract_hash': package.metric_contract.contract_hash, **package.metric_contract.payload()},
            claim_contract={'contract_hash': package.claim_contract.contract_hash, **package.claim_contract.payload()},
            admitted_plans=admitted, execution_estimates=estimates,
            dag=compile_operator_graph_dag(plan, registry), registry=registry)
        cases[rule] = SimpleNamespace(catalog=catalog, kwargs=kwargs, package_root=package_root, bundles=bundles)
    return cases


def _other_catalog(catalog):
    """自洽的另一份Lock身份，用于排除仅依赖外层文件摘要的假通过。"""
    payload = deepcopy(dict(catalog.payload))
    payload['compile_id'] = 'f'*24 if payload['compile_id'] != 'f'*24 else 'e'*24
    payload.pop('catalog_hash')
    payload['catalog_hash'] = typed_canonical_hash(payload)
    return CompiledCatalog.from_payload(payload)


def _rewrite_manifest(root, mutate):
    path = root/PLAN_MANIFEST
    manifest = json.loads(path.read_text(encoding='utf-8'))
    manifest.pop('manifest_hash')
    mutate(manifest)
    manifest['manifest_hash'] = typed_canonical_hash(manifest)
    path.write_text(canonical_json(manifest), encoding='utf-8')


@pytest.mark.parametrize('rule', RULE_DATASETS)
def test_date_plan_publish_load_preserves_frozen_catalog(tmp_path, plan_cases, monkeypatch, rule):
    case = plan_cases[rule]
    root = publish_operator_graph_research_plan(tmp_path/'plan', **case.kwargs, catalog=case.catalog).directory
    def no_default_catalog(*args, **kwargs):
        pytest.fail('恢复必须读取封存Catalog，不得读取当前默认目录')
    assert not hasattr(CompiledCatalog, 'load_default')
    manifest, admitted, dag, recipe, registry = load_operator_graph_research_plan(target=root)
    assert manifest['contract_version'] == 'research-cli-operator-graph-plan-v11'
    assert manifest['causal_catalog_lock'] == dict(case.catalog.payload)
    assert CompiledCatalog.from_payload(manifest['causal_catalog_lock']).catalog_hash == case.catalog.catalog_hash
    assert {key: value.plan_hash for key, value in admitted.items()} == {
        key: value.plan_hash for key, value in case.kwargs['admitted_plans'].items()}
    assert dag.dag_id == case.kwargs['dag'].dag_id
    assert recipe.recipe_hash == case.kwargs['plan'].recipe.recipe_hash
    assert registry.bundle_hashes == case.kwargs['registry'].bundle_hashes


@pytest.mark.parametrize('rule', RULE_DATASETS)
@pytest.mark.parametrize('catalog_kind', ['missing', 'replacement'])
def test_date_plan_publish_rejects_missing_or_replaced_catalog(tmp_path, plan_cases, rule, catalog_kind):
    case = plan_cases[rule]
    catalog = None if catalog_kind == 'missing' else _other_catalog(case.catalog)
    target = tmp_path/'plan'
    with pytest.raises(ResearchPackageError, match='冻结 Catalog'):
        publish_operator_graph_research_plan(target, **case.kwargs, catalog=catalog)
    assert not target.exists()
    assert not target.with_name('.plan.tmp').exists()


@pytest.mark.parametrize('rule', RULE_DATASETS)
@pytest.mark.parametrize('mutation', ['missing', 'replacement', 'downgrade'])
def test_date_plan_load_rejects_missing_or_replaced_catalog(tmp_path, plan_cases, rule, mutation):
    case = plan_cases[rule]
    root = publish_operator_graph_research_plan(tmp_path/'plan', **case.kwargs, catalog=case.catalog).directory
    def mutate(manifest):
        if mutation == 'replacement':
            manifest['causal_catalog_lock'] = dict(_other_catalog(case.catalog).payload)
        else:
            manifest.pop('causal_catalog_lock')
            if mutation == 'downgrade':
                manifest['contract_version'] = 'research-cli-operator-graph-plan-v10'
    _rewrite_manifest(root, mutate)
    with pytest.raises((ValueError, ResearchPackageError), match='版本无效' if mutation == 'downgrade' else 'schema|冻结 Catalog'):
        load_operator_graph_research_plan(target=root)


def test_next_session_plan_publish_load_does_not_require_catalog(tmp_path, plan_cases, monkeypatch):
    case = plan_cases['next_session_open']
    def no_catalog(*args, **kwargs):
        pytest.fail('旧next_session_open计划无需重建Catalog')
    monkeypatch.setattr(CompiledCatalog, 'from_payload', no_catalog)
    assert not hasattr(CompiledCatalog, 'load_default')
    root = publish_operator_graph_research_plan(tmp_path/'plan', **case.kwargs).directory
    manifest, admitted, dag, recipe, _ = load_operator_graph_research_plan(target=root)
    assert manifest['contract_version'] == 'research-cli-operator-graph-plan-v11'
    assert 'causal_catalog_lock' not in manifest
    assert dag.dag_id == case.kwargs['dag'].dag_id
    assert recipe.recipe_hash == case.kwargs['plan'].recipe.recipe_hash
    assert admitted['causal_feature'].daily_availability_rule == 'next_session_open'



def test_package_admit_persists_published_daily_feature(tmp_path, plan_cases, monkeypatch):
    """只替代外部数据源，走正式研究包准入、计划封存和恢复。"""
    from shutil import copytree
    from research_pipeline.application import research_plan
    from test_factor_publication_binding import _binding
    from test_project_causal_daily import _published

    case = plan_cases["next_session_open"]
    package = copytree(case.package_root, tmp_path / "package")
    path = package / "spec/research.yaml"
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    query = next(q for q in spec["requests"] if q["request_id"] == "causal_feature")
    query["dataset_id"] = "factor.fixture.daily"
    path.write_text(yaml.safe_dump(spec, allow_unicode=True), encoding="utf-8")
    publication = _binding()

    def sources(package, *, execution_budgets, query_result, **kwargs):
        plans = dict(case.kwargs["admitted_plans"])
        query = query_result.queries[query_result.request_ids.index("causal_feature")]
        plans["causal_feature"] = replace(
            _published(), query=query, catalog_hash=case.catalog.catalog_hash,
            factor_publication=publication, object_name=publication.storage[0].storage_table,
            field_nullables=(("date", False), ("value", False)), primary_key=("date",), instrument_field="value",
        )
        estimates = {k: _execution_estimate(v, execution_budgets[k]) for k, v in plans.items()}
        platform = dict(catalog_hash=case.catalog.catalog_hash, pit_contract_hash="6"*64,
                        drift_proof_hash="7"*64, execution_estimates_hash=typed_canonical_hash(
                            {k: v.to_dict() for k, v in sorted(estimates.items())}))
        return plans, estimates, platform, True

    monkeypatch.setattr(research_plan, "load_compiled_catalog", lambda _: case.catalog)
    monkeypatch.setattr(research_plan, "_auto_admit_queries", sources)
    args = SimpleNamespace(package=package, catalog_lock=tmp_path/"catalog", data_db=tmp_path/"source",
                           source_archive_root=None, extension_bundle=case.bundles, output=tmp_path/"plan")
    info = research_plan.admit_package(args)
    assert info["execution_ready"]
    _, admitted, _, recipe, _ = load_operator_graph_research_plan(target=args.output)
    assert admitted["causal_feature"].factor_publication == publication
    node = next(n for n in recipe.nodes if n.node_id == "project_causal_feature")
    assert node.parameters["causal_plan"]["kind"] == "feature"
