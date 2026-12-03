"""逻辑验收仅在同运行正式来源内共享。"""
from pathlib import Path

import pytest

from research_pipeline.data_plane.verification_lifecycle import RunScopedArtifactVerification, activate_artifact_verification
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.errors import RuntimeIntegrityError
from research_pipeline.runtime.logical_table_verification import bind_verified_table_input, verify_table_records


def source(tmp_path, session):
    store = ExternalArtifactStore(tmp_path / "external", verification_session=session)
    staging = store.prepare()
    (staging / "rows.json").write_text("[1,2]", encoding="utf-8")
    commit = store.commit(staging, artifact_name="splits", artifact_type="research.model-split-manifest.v2")
    return store, commit, store.objects_root / commit.semantic_hash


def test_success_shared_between_consumers_and_runs_are_separate(tmp_path):
    first = RunScopedArtifactVerification("first")
    store, commit, root = source(tmp_path, first)
    calls = []
    metadata = {"artifact_hash": "original", "table_hashes": {"samples": "logical"}}
    for session in (first, RunScopedArtifactVerification("second")):
        with activate_artifact_verification(session):
            local = ExternalArtifactStore(store.objects_root.parent, verification_session=session)
            local.verify(commit.semantic_hash)
            bind_verified_table_input(root, commit)
            for _ in range(2):
                bind_verified_table_input(root, commit)
                verify_table_records(root, "samples", metadata, lambda: calls.append(1))
    assert len(calls) == 2


def test_direct_calls_and_failed_verification_never_hit_cache(tmp_path):
    calls = []
    for _ in range(2):
        verify_table_records(tmp_path, "samples", {}, lambda: calls.append(1))
    session = RunScopedArtifactVerification("run")
    _, commit, root = source(tmp_path, session)
    with activate_artifact_verification(session):
        bind_verified_table_input(root, commit)
        def fail():
            calls.append(1)
            raise ValueError("逻辑值不符")
        for _ in range(2):
            with pytest.raises(ValueError):
                verify_table_records(root, "samples", {}, fail)
    assert len(calls) == 4


@pytest.mark.parametrize("replace", [False, True])
def test_source_changes_cannot_hit_or_rebind(tmp_path, replace):
    session = RunScopedArtifactVerification("run")
    _, commit, root = source(tmp_path, session)
    with activate_artifact_verification(session):
        bind_verified_table_input(root, commit)
        verify_table_records(root, "samples", {}, lambda: None)
        path = root / "rows.json"
        if replace:
            replacement = root / "replacement"
            replacement.write_text("[3,4]", encoding="utf-8")
            replacement.replace(path)
        else:
            path.write_text("[3,4,5]", encoding="utf-8")
        with pytest.raises(RuntimeIntegrityError, match="来源发生变化"):
            verify_table_records(root, "samples", {}, lambda: None)
        with pytest.raises(RuntimeIntegrityError, match="来源发生变化"):
            bind_verified_table_input(root, commit)


def test_changed_declaration_and_unverified_binding_rejected(tmp_path):
    session = RunScopedArtifactVerification("run")
    _, commit, root = source(tmp_path, session)
    with activate_artifact_verification(session):
        bind_verified_table_input(root, commit)
        metadata = {"table_partitions": {"samples": [{"path": "a", "records_hash": "original"}]}}
        verify_table_records(root, "samples", metadata, lambda: None)
        metadata["table_partitions"]["samples"][0]["records_hash"] = "changed"
        with pytest.raises(RuntimeIntegrityError, match="声明发生变化"):
            verify_table_records(root, "samples", metadata, lambda: None)
    with activate_artifact_verification(RunScopedArtifactVerification("unverified")):
        with pytest.raises(RuntimeIntegrityError, match="缺少"):
            bind_verified_table_input(root, commit)


@pytest.mark.parametrize("cached", [False, True])
def test_added_parquet_rejected_before_first_verify_and_cache_hit(tmp_path, cached):
    import pyarrow as pa
    import pyarrow.parquet as pq

    session = RunScopedArtifactVerification("run")
    store = ExternalArtifactStore(tmp_path / "external", verification_session=session)
    staging = store.prepare()
    (staging / "samples").mkdir()
    pq.write_table(pa.table({"value": [1.0]}), staging / "samples/part-00000.parquet")
    commit = store.commit(staging, artifact_name="splits", artifact_type="research.model-split-manifest.v2")
    root = store.objects_root / commit.semantic_hash
    calls = []
    with activate_artifact_verification(session):
        bind_verified_table_input(root, commit)
        if cached:
            verify_table_records(root, "samples", {}, lambda: calls.append(1))
        pq.write_table(pa.table({"value": [2.0]}), root / "samples/part-00001.parquet")
        with pytest.raises(RuntimeIntegrityError, match="文件集合发生变化"):
            verify_table_records(root, "samples", {}, lambda: calls.append(1))
    assert len(calls) == int(cached)


def test_isolated_worker_proxy_without_production_fact_verifies_and_keeps_failures_uncached(tmp_path):
    import pickle
    from research_pipeline.runtime.dag_parallel import _VerificationProxy, encode_transport
    from research_pipeline.runtime.logical_table_verification import verified_table_descriptor

    session = RunScopedArtifactVerification("supervisor")
    _, commit, root = source(tmp_path, session)
    requests = []
    class Channel:
        def request(self, operation, namespace, identity, descriptor):
            requests.append(namespace)
            assert operation == "verify" and namespace == "logical_table_input"
            with activate_artifact_verification(session):
                return pickle.loads(encode_transport(verified_table_descriptor(root, commit)))

    proxy = _VerificationProxy(Channel())
    calls = []
    with activate_artifact_verification(proxy):
        bind_verified_table_input(root, commit)
        for _ in range(2):
            verify_table_records(root, "samples", {}, lambda: calls.append(1))
        def fail():
            raise ValueError("完整逻辑验收失败")
        for _ in range(2):
            with pytest.raises(ValueError, match="完整逻辑验收失败"):
                verify_table_records(root, "unverified", {}, fail)
    assert len(calls) == 1
    assert requests == ["logical_table_input"]
    facts = proxy.lookup("logical_table_input", str(root))[2]
    assert set(facts) == {"samples"}
    assert "unverified" not in facts
