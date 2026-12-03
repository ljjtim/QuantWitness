"""封存模型来源验收的完整模型与训练边界。"""
import json
from pathlib import Path
from types import SimpleNamespace
import pandas as pd
import pytest
from research_pipeline.runtime import model_import_source as source
from research_pipeline.runtime import walk_forward_model_execution as runtime
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.errors import RuntimeIntegrityError
from test_model_fit_parallel import _prepare_split


@pytest.fixture
def complete(tmp_path):
    _, parameters = _prepare_split(tmp_path,candidate_alphas=(0.1,))
    runtime.execute_model_fit_artifact(split_root=tmp_path/'split',parameters=parameters,output_root=tmp_path/'fit',root_seed=7,max_memory_bytes=256*1024**2)
    store=ExternalArtifactStore(tmp_path/'external')
    staging=store.prepare()
    import shutil
    shutil.copytree(tmp_path/'fit',staging,dirs_exist_ok=True)
    commit=store.commit(staging,artifact_name='models',artifact_type='research.model-fits.v2')
    return tmp_path,store,commit


def validate(complete):
    root,store,commit=complete
    fit=store.objects_root/commit.semantic_hash
    return source._validate_models(fit,root/'split',commit,runtime._read_artifact_metadata(fit),runtime._read_artifact_metadata(root/'split'),{'root_seed':7})


def test_complete_small_models_validate_without_loading_pickle(complete,monkeypatch):
    import pickle
    monkeypatch.setattr(pickle,'load',lambda *a,**k:pytest.fail('来源验收不得加载pickle'))
    assert len(validate(complete))==2


@pytest.mark.parametrize('change',['scope','candidate','train_ids','version','model_path'])
def test_model_config_and_scope_replacement_rejected(complete,change):
    root,store,commit=complete
    fit=store.objects_root/commit.semantic_hash
    row=pd.read_parquet(fit/'models').iloc[0]
    path=fit/row.config_path
    config=json.loads(path.read_text())
    if change=='scope':config['fit_scope_ref']='f'*64
    elif change=='candidate':config['candidate']['model']['kwargs']['alpha']=999
    elif change=='train_ids':config['train_ids']=[]
    elif change=='version':config['versions']['numpy']='0.0.0'
    else:config['model_path']='missing.pkl'
    path.write_text(json.dumps(config))
    with pytest.raises((RuntimeIntegrityError,ValueError)):
        validate(complete)


def test_manifest_verification_rejects_source_change(monkeypatch):
    manifest={'schema':source.SCHEMA,'source_run_root':'source'}
    monkeypatch.setattr(source,'freeze_completed_model_source',lambda parameters:{**manifest,'event_chain_head':'changed'})
    with pytest.raises(RuntimeIntegrityError,match='发生变化'):
        source.verify_completed_model_source({'source_manifest_json':json.dumps(manifest)})


def test_imported_small_model_prediction_matches_original(complete,tmp_path):
    import numpy as np
    from research_pipeline.research.modeling.qlib import predict_bundle
    from test_qlib_model_integration import synthetic_samples
    root,store,commit=complete
    target=ExternalArtifactStore(tmp_path/'prediction-import')
    imported=target.import_verified(store,commit)
    original_root=store.objects_root/commit.semantic_hash
    imported_root=target.objects_root/imported.semantic_hash
    row=pd.read_parquet(original_root/'models').iloc[0].to_dict()
    samples,_=synthetic_samples()
    frame=samples.iloc[500:550]
    np.testing.assert_array_equal(predict_bundle(original_root,row,frame),predict_bundle(imported_root,row,frame))


def test_source_execution_uses_final_complete_attempt_and_rejects_other_failure(monkeypatch,tmp_path):
    from research_pipeline.platform import typed_canonical_hash
    from research_pipeline.runtime.contracts import ArtifactRef
    from research_pipeline.runtime.checkpoint import CheckpointStore
    fit_ref=ArtifactRef('models','research.model-fits.v2','a'*64,'b'*64)
    split_ref=ArtifactRef('splits','research.model-split-manifest.v2','c'*64,'d'*64)
    fit=SimpleNamespace(artifact_ref=fit_ref)
    split=SimpleNamespace(artifact_ref=split_ref)
    checkpoint=SimpleNamespace(outputs={'models':fit_ref},inputs=(split_ref,),root_seed=7,fixed_clock='2024-01-01T00:00:00+00:00',audit_environment_digest='e'*64,implementation_id='fit',to_dict=lambda:{'source':'original'})
    monkeypatch.setattr(CheckpointStore,'__init__',lambda self,*a,**k:(setattr(self,'checkpoints_root',tmp_path),setattr(self,'staging_root',tmp_path)) and None)
    monkeypatch.setattr(CheckpointStore,'_verify_content',staticmethod(lambda *a:checkpoint))
    monkeypatch.setattr(CheckpointStore,'verify_stored',lambda *a:SimpleNamespace(outputs={'splits':split_ref},implementation_id='research.model.split-manifest.v2'))
    monkeypatch.setattr(source,'require_inactive_owner',lambda *a:None)
    def event(kind,node,attempt,seq,payload):return SimpleNamespace(kind=kind,node_id=node,attempt_id=attempt,seq=seq,payload=payload)
    events=[event('execution_completed','fit','old',1,{}),event('checkpoint_committed','split','split-attempt',2,{'node_execution_id':'s'}),event('execution_completed','fit','new',3,{'result_hash':typed_canonical_hash({'models':fit_ref.to_dict()})}),event('checkpoint_prepared','fit','new',4,{'node_execution_id':'f'}),event('diagnostic','fit','new',5,{'error_code':'resource_exceeded'})]
    record={'contract_version':'research-runtime-operator-dag-run-v3','status':'failed','run_id':'run','root_seed':7,'fixed_clock':checkpoint.fixed_clock,'audit_manifest_digest':'e'*64,'dag':{'nodes':[{'node_id':'fit','implementation_id':'fit'},{'node_id':'split','implementation_id':'research.model.split-manifest.v2'}]}}
    projection=SimpleNamespace(run_status='failed',run_id='run',node_statuses={'split':'succeeded','fit':'exhausted'},attempt_statuses={'new':'failed'})
    result=source._source_execution(tmp_path,record,events,projection,'fit','split',fit,split)
    assert result['attempt_id']=='new' and not result['training_node_succeeded']
    record['dag']['nodes'][1]['implementation_id'] = 'project.custom.split'
    with pytest.raises(RuntimeIntegrityError, match='正式模型生产节点'):
        source._source_execution(tmp_path,record,events,projection,'fit','split',fit,split)
    record['dag']['nodes'][1]['implementation_id'] = 'research.model.split-manifest.v2'
    events[-1].payload={'error_code':'training_error'}
    with pytest.raises(RuntimeIntegrityError,match='资源超限'):
        source._source_execution(tmp_path,record,events,projection,'fit','split',fit,split)


def _publish_self_contained_model_result(tmp_path: Path):
    import shutil
    from research_pipeline.platform import canonical_json
    from research_pipeline.results import (
        QLIB_MODEL_INVENTORY_SCHEMA_ID, ResultAssembler, ResultSpec, ResultStore, ResultTableSpec,
    )
    from test_result_bundle import HASH_A, HASH_B, HASH_C, HASH_D, _data_reference, _proof, _runtime_fixture, _spec
    from test_research_semantic_contracts import _semantics

    _, parameters = _prepare_split(tmp_path / "work", candidate_alphas=(0.1,))
    runtime.execute_model_fit_artifact(
        split_root=tmp_path / "work" / "split",
        parameters=parameters,
        output_root=tmp_path / "work" / "fit",
        root_seed=7,
        max_memory_bytes=256 * 1024**2,
    )
    run_root, result_root, _ = _runtime_fixture(tmp_path / "run")
    semantics = _semantics()
    semantics_hash = semantics.semantics_hash
    split_meta_path = tmp_path / "work" / "split" / "artifact-metadata.json"
    split_meta = json.loads(split_meta_path.read_text(encoding="utf-8"))
    split_meta["semantics_hash"] = semantics_hash
    split_meta.pop("artifact_hash", None)
    from research_pipeline.platform import typed_canonical_hash
    split_meta["artifact_hash"] = typed_canonical_hash(split_meta)
    split_meta_path.write_text(canonical_json(split_meta), encoding="utf-8")

    # 同步 fit_metadata 中的 split_artifact_hash
    fit_meta_path = tmp_path / "work" / "fit" / "artifact-metadata.json"
    fit_meta = json.loads(fit_meta_path.read_text(encoding="utf-8"))
    fit_meta["split_artifact_hash"] = split_meta["artifact_hash"]
    fit_meta.pop("artifact_hash", None)
    fit_meta["artifact_hash"] = typed_canonical_hash(fit_meta)
    fit_meta_path.write_text(canonical_json(fit_meta), encoding="utf-8")

    external = ExternalArtifactStore(run_root / "external-artifacts")
    split_stage = external.prepare()
    shutil.copytree(tmp_path / "work" / "split", split_stage, dirs_exist_ok=True)
    split_commit = external.commit(split_stage, artifact_name="splits", artifact_type="research.model-split-manifest.v2")

    fit_stage = external.prepare()
    shutil.copytree(tmp_path / "work" / "fit", fit_stage, dirs_exist_ok=True)
    fit_commit = external.commit(fit_stage, artifact_name="models", artifact_type="research.model-fits.v2")

    record_path = run_root / "operator-dag-run.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["root_seed"] = 7
    record["dag"] = {
        "nodes": [
            {"node_id": "statistics", "implementation_id": "test.stat.v1", "output_types": [{"port": "statistics", "artifact_type": "research.stat.v1"}]},
            {"node_id": "feat", "implementation_id": "research.features.v1", "output_types": [{"port": "features", "artifact_type": "research.feature-set.v1"}]},
            {"node_id": "lbl", "implementation_id": "research.labels.v1", "output_types": [{"port": "labels", "artifact_type": "research.label.v1"}]},
            {"node_id": "split", "implementation_id": "research.model.split-manifest.v2", "output_types": [{"port": "splits", "artifact_type": "research.model-split-manifest.v2"}]},
            {"node_id": "fit", "implementation_id": "research.model.fit.v2", "output_types": [{"port": "models", "artifact_type": "research.model-fits.v2"}]},
        ]
    }
    record["dag_id"] = typed_canonical_hash(record["dag"])
    record["outputs"]["split"] = {"splits": split_commit.artifact_ref.to_dict()}
    record["outputs"]["fit"] = {"models": fit_commit.artifact_ref.to_dict()}
    record_path.write_text(canonical_json(record), encoding="utf-8")
    (run_root / "research.semantics.json").write_text(
        canonical_json({**semantics.to_dict(), "effective_claim_level": "research_observation"}),
        encoding="utf-8",
    )
    (run_root / "research.identity.json").write_text(
        canonical_json({"package_hash": HASH_B, "plan_hash": HASH_C}),
        encoding="utf-8",
    )
    result_spec = ResultSpec.build((
        *_spec().tables,
        ResultTableSpec("samples", "diagnostic", "split", "splits", "research.model-split-manifest.v2", "research.model-split-manifest.v2", "samples"),
        ResultTableSpec("models", "diagnostic", "fit", "models", "research.model-fits.v2", QLIB_MODEL_INVENTORY_SCHEMA_ID, "models"),
        ResultTableSpec("fit_audit", "diagnostic", "fit", "models", "research.model-fits.v2", "research.model-fit-audit.v1", "fit_audit"),
    ))
    from dataclasses import replace as _replace_dc
    from research_pipeline.runtime.store import EventStore
    projection = EventStore(run_root).replay()
    bundle, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root,
        project_id="research_package_test",
        package_hash=HASH_B,
        plan_hash=HASH_C,
        result_spec=result_spec,
        catalog_hashes={"prices": HASH_D},
        data_references={"prices": _data_reference()},
        metric_proofs=(_proof(),),
        implementation_manifest_hash=HASH_A,
        claim_level="research_observation",
        formal_input_request_ids=("prices",),
        input_claim_ceilings={"prices": "research_observation"},
        runtime_projection=_replace_dc(
            projection,
            node_statuses={n["node_id"]: "succeeded" for n in record["dag"]["nodes"]},
        ),
    )
    return run_root, result_root, bundle, directory, split_commit, fit_commit


def test_published_result_freeze_validates_after_run_root_deleted(tmp_path):
    from research_pipeline.platform.immutable_files import remove_tree
    run_root, result_root, bundle, directory, _, _ = _publish_self_contained_model_result(tmp_path)
    assert "model-provenance.json" in bundle.control_files
    remove_tree(run_root)

    params = {
        "source_result_directory": str(directory),
        "source_result_store": str(result_root),
    }
    manifest = source.freeze_completed_model_source(params)
    assert manifest["source_kind"] == "published_result"
    assert manifest["source_result_id"] == bundle.result_id
    assert len(manifest["models"]) == 2
    source.verify_completed_model_source({"source_manifest_json": json.dumps(manifest)})

    # 篡改 model-provenance.json 必须触发拒绝。
    (directory / "model-provenance.json").write_text("{}", encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="控制文件摘要漂移|校验失败"):
        source.freeze_completed_model_source(params)


def test_legacy_result_without_provenance_fails_honestly_with_open_snapshot_guidance(tmp_path):
    from test_result_qlib_support import _model_result

    _, result_root, bundle, directory, _ = _model_result(tmp_path)
    assert not bundle.control_files
    with pytest.raises(RuntimeIntegrityError, match="ResultStore\\.open_snapshot.*predict_bundle"):
        source.freeze_completed_model_source({
            "source_result_directory": str(directory),
            "source_result_store": str(result_root),
        })


def test_published_result_import_rejects_bad_paths_and_non_fit_provenance(tmp_path):
    import hashlib
    from research_pipeline.platform import canonical_json, typed_canonical_hash

    with pytest.raises(RuntimeIntegrityError, match="不可访问"):
        source.freeze_completed_model_source({
            "source_result_directory": str(tmp_path / "missing-result"),
        })

    # 测试浅路径（盘符下一级目录，parents 不足 3 层）拒绝默认 ResultStore 推断。
    anchor = Path(tmp_path.anchor) if tmp_path.anchor else Path("/")
    with pytest.raises(RuntimeIntegrityError, match="层级无效"):
        source.freeze_completed_model_source({"source_result_directory": str(anchor)})

    _, result_root, _, directory, _, _ = _publish_self_contained_model_result(tmp_path / "case")
    provenance = json.loads((directory / "model-provenance.json").read_text(encoding="utf-8"))
    for node in provenance["dag_nodes"]:
        if node["node_id"] == "fit":
            node["implementation_id"] = "project.custom.fit"
    raw = canonical_json(provenance).encode("utf-8")
    (directory / "model-provenance.json").write_bytes(raw)
    bundle_json = json.loads((directory / "result.json").read_text(encoding="utf-8"))
    bundle_json["control_files"]["model-provenance.json"] = hashlib.sha256(raw).hexdigest()
    bundle_json.pop("result_id")
    new_id = typed_canonical_hash(bundle_json)
    bundle_json["result_id"] = new_id
    (directory / "result.json").write_text(canonical_json(bundle_json), encoding="utf-8")
    (directory / "COMMITTED").write_text(new_id, encoding="ascii")
    forged_dir = directory.with_name(new_id)
    directory.rename(forged_dir)
    with pytest.raises(RuntimeIntegrityError, match="来源fit不是正式模型生产节点"):
        source.freeze_completed_model_source({
            "source_result_directory": str(forged_dir),
            "source_result_store": str(result_root),
        })


@pytest.mark.parametrize('changed',['none','identity','semantics','split'])
def test_source_research_facts_bind_original_plan(tmp_path,monkeypatch,changed):
    from research_pipeline.research.semantics import ResearchSemantics
    semantics={'features':['feature'],'labels':['label'],'semantics_hash':'original'}
    identity={'package_hash':'package','plan_hash':'plan'}
    plan={'research_identity':dict(identity),'research_semantics':dict(semantics),'effective_claim_level':'research_observation'}
    payloads={'research.semantics.json':{**semantics,'effective_claim_level':'research_observation'},'research.identity.json':dict(identity),'operator-dag-invocation.json':{'plan':str(tmp_path)},'research-plan.json':plan}
    monkeypatch.setattr(source,'_json',lambda path:payloads[Path(path).name])
    parsed=SimpleNamespace(to_dict=lambda:semantics,semantics_hash='original')
    monkeypatch.setattr(ResearchSemantics,'from_dict',lambda value:parsed)
    split={'semantics_hash':'original'}
    if changed=='identity':payloads['research.identity.json']['package_hash']='replacement'
    if changed=='semantics':plan['research_semantics']={'changed':True}
    if changed=='split':split['semantics_hash']='changed'
    if changed=='none':
        actual=source._source_research_facts(tmp_path,split)
        assert actual==(payloads['research.semantics.json'],identity)
    else:
        with pytest.raises(RuntimeIntegrityError):source._source_research_facts(tmp_path,split)
