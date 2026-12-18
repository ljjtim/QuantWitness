"""正式生产事实在串行及spawn验证通道中绑定同一封存表。"""
import pickle
import multiprocessing
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification, activate_artifact_verification,
)
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.runtime.dag_parallel import _VerificationProxy, encode_transport
from research_pipeline.runtime.errors import RuntimeIntegrityError
from research_pipeline.runtime.external_artifact import ExternalArtifactStore, parquet_descriptor
from research_pipeline.runtime.logical_table_verification import (
    bind_verified_table_input, register_produced_tables, verify_table_records,
    verified_table_descriptor,
)


def source(tmp_path, session, *, rows=2):
    store = ExternalArtifactStore(tmp_path / 'external', verification_session=session)
    staging = store.prepare()
    (staging / 'samples').mkdir()
    pq.write_table(pa.table({'value': [1., 2.]}), staging / 'samples/part-00000.parquet')
    items = [parquet_descriptor(staging / 'samples/part-00000.parquet')]
    metadata = {'row_counts': {'samples': rows},
                'table_partitions': {'samples': items},
                'table_hash_modes': {'samples': 'parquet-files-v1'},
                'table_hashes': {'samples': typed_canonical_hash(items)}}
    metadata['artifact_hash'] = typed_canonical_hash(metadata)
    (staging / 'artifact-metadata.json').write_text(canonical_json(metadata), encoding='utf8')
    commit = store.commit(staging, artifact_name='splits', artifact_type='research.model-split-manifest.v2')
    return store.objects_root / commit.semantic_hash, commit, metadata


def consumer(session, root, commit, spawn):
    if not spawn:
        return session

    class Channel:
        def request(self, operation, namespace, identity, descriptor):
            assert operation == 'verify'
            assert namespace == 'logical_table_input'
            assert identity == str(root)
            assert descriptor == {'root': str(root), 'commit': commit.to_dict()}
            with activate_artifact_verification(session):
                return pickle.loads(encode_transport(verified_table_descriptor(root, commit)))

    return _VerificationProxy(Channel())


@pytest.mark.parametrize('spawn', [False, True])
@pytest.mark.parametrize('proven', [False, True])
def test_only_produced_tables_skip_complete_record_verification(tmp_path, spawn, proven):
    session = RunScopedArtifactVerification('producer')
    root, commit, metadata = source(tmp_path, session)
    if proven:
        register_produced_tables(session, root, commit)
    calls = []
    with activate_artifact_verification(consumer(session, root, commit, spawn)):
        bind_verified_table_input(root, commit)
        verify_table_records(root, 'samples', metadata, lambda: calls.append(True))
    assert calls == ([] if proven else [True])


@pytest.mark.parametrize('spawn', [False, True])
@pytest.mark.parametrize('change', ['metadata', 'replace', 'add', 'remove'])
def test_produced_fact_cannot_hide_changed_source_or_declaration(tmp_path, spawn, change):
    session = RunScopedArtifactVerification('producer')
    root, commit, metadata = source(tmp_path, session)
    register_produced_tables(session, root, commit)
    active = consumer(session, root, commit, spawn)
    with activate_artifact_verification(active):
        bind_verified_table_input(root, commit)
        if change == 'metadata':
            metadata['row_counts']['samples'] = 3
        elif change == 'replace':
            replacement = root / 'replacement.parquet'
            pq.write_table(pa.table({'value': [3., 4., 5.]}), replacement)
            replacement.replace(root / 'samples/part-00000.parquet')
        elif change == 'add':
            pq.write_table(pa.table({'value': [3.]}), root / 'samples/part-00001.parquet')
        else:
            (root / 'samples/part-00000.parquet').unlink()
        with pytest.raises(RuntimeIntegrityError):
            verify_table_records(root, 'samples', metadata,
                                 lambda: pytest.fail('已变化的生产事实不能回退为成功验收'))


def test_production_registration_checks_footer_rows_and_current_run_files(tmp_path):
    session = RunScopedArtifactVerification('producer')
    root, commit, _ = source(tmp_path, session, rows=3)
    with pytest.raises(RuntimeIntegrityError, match='分区声明'):
        register_produced_tables(session, root, commit)
    assert session.lookup('produced_table_input', str(root)) is None
    with pytest.raises(RuntimeIntegrityError, match='文件完整验收'):
        register_produced_tables(RunScopedArtifactVerification('other-run'), root, commit)


@pytest.mark.parametrize('change', [None, 'order', 'hash', 'rows'])
def test_partition_proof_binds_order_hash_and_footer_rows(tmp_path, change):
    session = RunScopedArtifactVerification('partitions')
    store = ExternalArtifactStore(tmp_path / 'external', verification_session=session)
    staging = store.prepare()
    (staging / 'samples').mkdir()
    descriptors = []
    for index in range(2):
        name = f'part-{index:05d}.parquet'
        pq.write_table(pa.table({'value': [float(index)]}), staging / 'samples' / name)
        descriptors.append(parquet_descriptor(staging / 'samples' / name))
    metadata = {'row_counts': {'samples': 2},
                'table_hash_modes': {'samples': 'parquet-files-v1'},
                'table_hashes': {'samples': typed_canonical_hash(descriptors)},
                'table_partitions': {'samples': descriptors}}
    if change == 'order':
        descriptors.reverse()
    elif change == 'hash':
        descriptors[0]['sha256'] = '0' * 64
    elif change == 'rows':
        descriptors[0]['row_count'] = 2
    metadata['artifact_hash'] = typed_canonical_hash(metadata)
    (staging / 'artifact-metadata.json').write_text(canonical_json(metadata), encoding='utf8')
    commit = store.commit(staging, artifact_name='splits', artifact_type='research.model-split-manifest.v2')
    root = store.objects_root / commit.semantic_hash
    if change:
        with pytest.raises(RuntimeIntegrityError, match='分区声明'):
            register_produced_tables(session, root, commit)
        assert session.lookup('produced_table_input', str(root)) is None
    else:
        register_produced_tables(session, root, commit)
        with activate_artifact_verification(session):
            bind_verified_table_input(root, commit)
            verify_table_records(root, 'samples', metadata,
                                 lambda: pytest.fail('正式分区证明不应逐记录编码'))


def _spawn_consume_proof(pipe, root, commit_payload, metadata):
    from research_pipeline.runtime.dag_parallel import _Channel
    from research_pipeline.runtime.external_artifact import ExternalArtifactCommit
    commit = ExternalArtifactCommit.from_dict(commit_payload)
    proxy = _VerificationProxy(_Channel(pipe, 'run', 'attempt'))
    calls = []
    with activate_artifact_verification(proxy):
        bind_verified_table_input(Path(root), commit)
        verify_table_records(root, 'samples', metadata, lambda: calls.append(True))
    pipe.send_bytes(encode_transport(('done', calls, pq.read_table(Path(root) / 'samples').to_pydict())))
    pipe.close()


def test_real_spawn_receives_supervisor_production_fact(tmp_path):
    from research_pipeline.runtime.dag_parallel import SpawnCall
    session = RunScopedArtifactVerification('supervisor')
    root, commit, metadata = source(tmp_path, session)
    register_produced_tables(session, root, commit)
    store = ExternalArtifactStore(root.parent.parent, verification_session=session)
    call = SpawnCall('', '', None, b'', 'run', 'attempt', store, session, None)
    context = multiprocessing.get_context('spawn')
    parent, child = context.Pipe()
    process = context.Process(target=_spawn_consume_proof,
                              args=(child, str(root), commit.to_dict(), metadata))
    try:
        process.start()
        child.close()

        assert parent.poll(20), 'spawn未请求正式证明'
        message = pickle.loads(parent.recv_bytes())
        assert message[0] == 'request'
        parent.send_bytes(encode_transport((True, call.service(message))))
        assert parent.poll(20), 'spawn未完成证明消费'
        assert pickle.loads(parent.recv_bytes()) == ('done', [], {'value': [1., 2.]})
        process.join(10)
        assert process.exitcode == 0
    finally:
        if process.is_alive():
            process.terminate()
            process.join(5)
        parent.close()
        child.close()


@pytest.mark.parametrize('partitioned', [False, True])
@pytest.mark.parametrize('proven', [False, True])
def test_all_model_table_consumers_use_facts_without_skipping_batches(tmp_path, monkeypatch, partitioned, proven):
    import pandas as pd
    from research_pipeline.research.dataframe_budget import PandasFrameBudget
    from research_pipeline.runtime import walk_forward_model_execution as execution
    session = RunScopedArtifactVerification('consumer')
    store = ExternalArtifactStore(tmp_path / 'external', verification_session=session)
    staging = store.prepare()
    frames = [pd.DataFrame({'value': [1., 2.], 'fold_id': ['f1', 'f1'], 'fold_role': ['validation', 'validation']})]
    if partitioned:
        frames.append(pd.DataFrame({'value': [3.], 'fold_id': ['f2'], 'fold_role': ['test']}))
    execution._write_partitioned_artifact(
        staging, partitioned_tables={'samples': iter(frames)} if partitioned else {},
        tables=lambda: {} if partitioned else {'samples': frames[0]}, status='succeeded', extra={},
    )
    commit = store.commit(staging, artifact_name='splits', artifact_type='research.model-split-manifest.v2')
    root = store.objects_root / commit.semantic_hash
    metadata = execution._read_artifact_metadata(root)
    if proven:
        register_produced_tables(session, root, commit)
    from research_pipeline.runtime import logical_table_verification, model_artifact_io

    def forbidden(*args, **kwargs):
        pytest.fail("已提交的文件不得重算文件摘要或记录摘要")

    monkeypatch.setattr(logical_table_verification, 'parquet_descriptor', forbidden)
    monkeypatch.setattr(model_artifact_io, '_records', forbidden)
    with activate_artifact_verification(session):
        bind_verified_table_input(root, commit)
        budget = PandasFrameBudget(1024**3)
        frame, _ = execution._load_table(root, 'samples', frame_budget=budget)
        assert frame.value.tolist() == ([1., 2., 3.] if partitioned else [1., 2.])
        budget.release_frame(frame)
        projected, _ = execution._load_table(root, 'samples', columns=('value',), frame_budget=budget)
        assert projected.value.tolist() == frame.value.tolist()
        assert list(projected) == ['value']
        budget.release_frame(projected)
        batches = []
        execution._load_projected_table(execution._table_paths(root, 'samples'), 'samples', metadata,
            ('value',), budget, batch_consumer=lambda batch: batches.extend(batch.value.tolist()))
        assert batches == frame.value.tolist()
        parts = [part.copy() for part in execution._iter_table_frames(root, 'samples', frame_budget=budget,
                                                                    fold_role='validation')]
        assert pd.concat(parts).value.tolist() == [1., 2.]
