"""成功因果批次只释放已交接工作副本，失败和保护材料保留。"""
import json
from pathlib import Path

import pytest

from research_pipeline.runtime.artifact_lifecycle import CausalBatchLifecycle
from research_pipeline.runtime.external_artifact import ExternalArtifactStore


def case(tmp_path):
    root = tmp_path / 'work'
    batch = root / 'causal-000000'
    batch.mkdir(parents=True)
    (batch / 'result.json').write_text('{}')
    (batch / 'outputs').mkdir()
    (batch / 'outputs/data.bin').write_bytes(b'original')
    external = ExternalArtifactStore(tmp_path / 'external')
    stage = external.prepare()
    (stage / 'attached.bin').write_bytes(b'core-attached-time-facts')
    commit = external.commit(stage, artifact_name='out', artifact_type='project.fixture')
    return root, batch, external, commit


def test_completed_session_task_releases_directory_but_keeps_formal_output(tmp_path):
    root, batch, external, commit = case(tmp_path)
    lifecycle = CausalBatchLifecycle(root, external)
    lifecycle.release(batch, commits=[commit], batch_index=0, task_completed=True,
                      core_accepted=True, resources_accepted=True)
    assert not batch.exists()
    assert external.verify(commit.semantic_hash) == commit
    assert json.loads(lifecycle.journal.read_text())['batch_index'] == 0


@pytest.mark.parametrize('reason', ['task', 'core', 'resource', 'boundary'])
def test_unaccepted_or_protected_batch_is_retained(tmp_path, reason):
    root, batch, external, commit = case(tmp_path)
    if reason == 'protected':
        (batch / '.pin').touch()
    lifecycle = CausalBatchLifecycle(root, external)
    with pytest.raises(ValueError):
        lifecycle.release(root if reason == 'boundary' else batch, commits=[commit], batch_index=0,
                          task_completed=reason != 'task', core_accepted=reason != 'core',
                          resources_accepted=reason != 'resource')
    assert (batch / 'outputs/data.bin').exists()


def test_many_successful_batches_keep_work_tree_bounded(tmp_path):
    root, first, external, commit = case(tmp_path)
    lifecycle = CausalBatchLifecycle(root, external)
    for index in range(40):
        batch = first if index == 0 else root / f'causal-{index:06d}'
        if index:
            batch.mkdir()
            (batch / 'payload').write_bytes(b'output')
        lifecycle.release(batch, commits=[commit], batch_index=index,
                          task_completed=True, core_accepted=True, resources_accepted=True)
        assert not any(path.is_dir() for path in root.iterdir())
    assert len(lifecycle.journal.read_text().splitlines()) == 40
    assert external.verify(commit.semantic_hash) == commit


def test_formal_commit_verification_failure_keeps_work_copy(tmp_path, monkeypatch):
    root, batch, external, commit = case(tmp_path)
    def reject(*args):
        raise ValueError('正式提交不可验证')
    monkeypatch.setattr(external, 'verify', reject)
    with pytest.raises(ValueError, match='正式提交不可验证'):
        CausalBatchLifecycle(root, external).release(batch, commits=[commit], batch_index=0,
            task_completed=True, core_accepted=True, resources_accepted=True)
    assert (batch / 'outputs/data.bin').is_file()
    assert not (root / 'causal-handoffs.jsonl').exists()


@pytest.mark.parametrize('marker_parent', ['run', 'work', 'attempt', 'batch'])
def test_ancestor_protection_uses_real_run_owner(tmp_path, marker_parent):
    from types import SimpleNamespace
    run = tmp_path / 'run'
    root = run / 'work' / 'attempt'
    root.mkdir(parents=True)
    _, batch, external, commit = case(root)
    batch_root = batch.parent
    owner = SimpleNamespace(root=run)
    parent = {'run': run, 'work': run / 'work', 'attempt': root, 'batch': batch}[marker_parent]
    (parent / '.pin').touch()
    record = CausalBatchLifecycle(batch_root, external, owner=owner).release(batch,
        commits=[commit], batch_index=0, task_completed=True, core_accepted=True, resources_accepted=True)
    assert record['protection_reasons']
    assert (batch / 'outputs/data.bin').is_file()


def test_cleanup_failure_is_diagnostic_after_formal_acceptance(tmp_path, monkeypatch, caplog):
    root, batch, external, commit = case(tmp_path)
    original = Path.unlink
    def reject_payload(path, *args, **kwargs):
        if path.name == 'data.bin':
            raise PermissionError('文件仍占用')
        return original(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'unlink', reject_payload)
    record = CausalBatchLifecycle(root, external).release(batch, commits=[commit], batch_index=0,
        task_completed=True, core_accepted=True, resources_accepted=True)
    assert 'cleanup_error' in record
    assert (batch / 'outputs/data.bin').is_file()
    assert '工作副本保留' in caplog.text
