"""已完成模型声明与准备入口不更改来源状态。"""
from types import SimpleNamespace
from pathlib import Path
import json
import pytest
from research_pipeline.packages.model_import_admission import validate_model_import_parameters
from research_pipeline.packages.models import ResearchPackageError


def parameters(tmp_path):
    return dict(source_run_root=str(tmp_path),source_fit_artifact='a'*64,source_split_artifact='b'*64,
        source_fit_node_id='fit',source_split_node_id='split')


def manifest(p):
    return dict(source_run_root=p['source_run_root'],source_fit_node_id=p['source_fit_node_id'],source_split_node_id=p['source_split_node_id'],fit_commit={'semantic_hash':'a'*64,'artifact_name':'models'},
        split_commit={'semantic_hash':'b'*64,'artifact_name':'splits'})


def test_unfrozen_declaration_is_only_allowed_before_admission(tmp_path):
    p=parameters(tmp_path);validate_model_import_parameters(p)
    with pytest.raises(ResearchPackageError,match='冻结'):validate_model_import_parameters(p,require_frozen=True)
    p['source_manifest_json']=json.dumps(manifest(p));validate_model_import_parameters(p,require_frozen=True)


@pytest.mark.parametrize('field',['source_run_root','source_fit_artifact','source_split_artifact','source_fit_node_id','source_split_node_id'])
def test_source_substitution_rejected(tmp_path,field):
    p=parameters(tmp_path);p['source_manifest_json']=json.dumps(manifest(p))
    p[field]=str(tmp_path/'other') if field=='source_run_root' else 'c'*64
    with pytest.raises(ResearchPackageError):validate_model_import_parameters(p)


def test_application_freezes_once_and_restore_verifies(tmp_path,monkeypatch):
    from research_pipeline.application import model_import_preparation as preparation
    from research_pipeline.runtime import model_import
    calls=[];p=parameters(tmp_path)
    monkeypatch.setattr(model_import,'freeze_completed_model_source',lambda values:(calls.append('freeze') or manifest(values)))
    monkeypatch.setattr(model_import,'verify_completed_model_source',lambda values:calls.append('verify'))
    package=SimpleNamespace(spec_payload={'graph':{'nodes':[{'operator_id':'research.model.import','parameters':p}]}},
        package_slug='import',display_name='导入',package_version='1.0.0',builder_id='operator_graph_plan_v1',
        sources=(),localizations=(),metric_contract=None,claim_contract=None,minute_scope_inputs={})
    monkeypatch.setattr(preparation.ResearchPackage,'build',lambda **kwargs:SimpleNamespace(**kwargs))
    frozen=preparation.freeze_model_import_sources(package);assert calls==['freeze'];assert 'source_manifest_json' not in p
    again=preparation.freeze_model_import_sources(frozen);assert calls==['freeze','verify']
    node=SimpleNamespace(operator_id='research.model.import',parameters=again.spec_payload['graph']['nodes'][0]['parameters'])
    preparation.verify_model_import_sources(SimpleNamespace(nodes=[node]));assert calls==['freeze','verify']


def test_import_semantics_requires_equal_source_and_producers(tmp_path):
    from research_pipeline.packages.model_import_admission import imported_research_semantics_match
    from research_pipeline.research.semantics import ResearchSemantics
    from test_research_semantic_contracts import _semantics
    semantics=_semantics();raw=semantics.to_dict();raw['effective_claim_level']='research_observation'
    p=parameters(tmp_path);m=manifest(p);m.update(research_semantics=raw,research_identity={'package_id':'source'},source_record={'dag':{'nodes':[{'output_types':[{'artifact_type':'research.feature-set.v1'},{'artifact_type':'research.label.v1'}]}]}})
    p['source_manifest_json']=json.dumps(m);recipe=SimpleNamespace(nodes=[SimpleNamespace(operator_id='research.model.import',parameters=p)])
    assert imported_research_semantics_match(recipe,semantics)
    m['source_record']['dag']['nodes']=[];p['source_manifest_json']=json.dumps(m)
    with pytest.raises(ResearchPackageError,match='生产证明'):imported_research_semantics_match(recipe,semantics)
    m['source_record']['dag']['nodes']=[{'output_types':[{'artifact_type':'research.feature-set.v1'},{'artifact_type':'research.label.v1'}]}]
    m.pop('research_identity');p['source_manifest_json']=json.dumps(m)
    with pytest.raises(ResearchPackageError,match='研究语义与身份'):imported_research_semantics_match(recipe,semantics)


def test_published_result_and_legacy_source_fields_are_mutually_exclusive(tmp_path):
    res_dir = tmp_path / "results/proj/run/res"
    p = {"source_result_directory": str(res_dir)}
    validate_model_import_parameters(p)
    with pytest.raises(ResearchPackageError, match="冻结source_manifest_json"):
        validate_model_import_parameters(p, require_frozen=True)

    mixed = {**p, "source_run_root": str(tmp_path / "run")}
    with pytest.raises(ResearchPackageError, match="互斥"):
        validate_model_import_parameters(mixed)

    store_only = {"source_result_store": str(tmp_path / "results")}
    with pytest.raises(ResearchPackageError, match="必须提供 source_result_directory"):
        validate_model_import_parameters(store_only)

    manifest = {
        "source_kind": "published_result",
        "source_result_directory": str(res_dir),
        "source_result_store": str(tmp_path / "results"),
        "source_result_id": "a" * 64,
        "fit_files": {},
        "split_files": {},
        "fit_tables": [],
        "split_tables": [],
    }
    p["source_manifest_json"] = json.dumps(manifest)
    validate_model_import_parameters(p, require_frozen=True)

    bad = dict(p, source_result_directory=str(tmp_path / "other"))
    with pytest.raises(ResearchPackageError, match="Result目录不一致"):
        validate_model_import_parameters(bad, require_frozen=True)


def test_published_result_freeze_and_semantics_match(tmp_path):
    from research_pipeline.packages.model_import_admission import imported_research_semantics_match
    from test_research_semantic_contracts import _semantics

    semantics = _semantics()
    raw = semantics.to_dict()
    raw["effective_claim_level"] = "research_observation"
    res_dir = tmp_path / "results/proj/run/res"
    manifest = {
        "source_kind": "published_result",
        "source_result_directory": str(res_dir),
        "source_result_store": str(tmp_path / "results"),
        "source_result_id": "a" * 64,
        "fit_files": {"models/part-0.parquet": "b" * 64},
        "split_files": {"samples/part-0.parquet": "c" * 64},
        "fit_tables": [{"table_id": "models", "path_prefix": "models", "files": {}}],
        "split_tables": [{"table_id": "samples", "path_prefix": "samples", "files": {}}],
        "research_semantics": raw,
        "research_identity": {"package_id": "source"},
        "source_record": {"dag": {"nodes": [{"output_types": [{"artifact_type": "research.feature-set.v1"}, {"artifact_type": "research.label.v1"}]}]}},
    }
    p = {
        "source_result_directory": str(res_dir),
        "source_manifest_json": json.dumps(manifest),
    }
    recipe = SimpleNamespace(nodes=[SimpleNamespace(operator_id="research.model.import", parameters=p)])
    assert imported_research_semantics_match(recipe, semantics)

