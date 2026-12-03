"""Direct描述的单次验证和变更拒绝。"""
from pathlib import Path
from types import SimpleNamespace
import pytest
from research_pipeline.data_plane import RunScopedArtifactVerification, activate_artifact_verification, SnapshotIntegrityError
from research_pipeline.data_plane.direct_sources import _load_descriptor


def test_descriptor_cache_is_run_scoped_and_rejects_changes(tmp_path,monkeypatch):
    import research_pipeline.data_plane.direct_sources as module
    from research_pipeline.data_plane.path_policy import PathRolePolicy
    path=tmp_path/'source.json';path.write_text('{}',encoding='utf8')
    resolver=SimpleNamespace(allowed_root=tmp_path,path_policy=PathRolePolicy())
    reference=SimpleNamespace(relative_path='source.json',descriptor_hash='frozen',source_identity='s',schema_hash='h',source_revision_hash='r')
    calls=[]
    def read(path,reference):
        calls.append(path)
        return {'nested':{'value':1},'source_identity':'s','schema_hash':'h','source_revision_hash':'r'}
    monkeypatch.setattr(module,'_read_verified_descriptor',read)
    with activate_artifact_verification(RunScopedArtifactVerification('first')):
        first=_load_descriptor(resolver,reference);first['nested']['value']=2
        assert _load_descriptor(resolver,reference)=={'nested':{'value':1},'source_identity':'s','schema_hash':'h','source_revision_hash':'r'}
        assert len(calls)==1
        path.write_text('{"changed":true}',encoding='utf8')
        with pytest.raises(SnapshotIntegrityError,match='描述发生变化'):_load_descriptor(resolver,reference)
    with activate_artifact_verification(RunScopedArtifactVerification('second')):
        assert _load_descriptor(resolver,reference)=={'nested':{'value':1},'source_identity':'s','schema_hash':'h','source_revision_hash':'r'}
    assert len(calls)==2
