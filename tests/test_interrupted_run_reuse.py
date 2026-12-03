"""已退出的中断运行只读复用显式成功节点闭包。"""
import json
import os
import psutil
import pytest

from research_pipeline.platform import canonical_json
from research_pipeline.runtime.failed_run_reuse import prepare_failed_run_reuse
from research_pipeline.runtime.errors import RuntimeIntegrityError
from research_pipeline.runtime.liveness import RuntimeLiveness
from research_pipeline.runtime.store import EventStore
from test_cross_run_reuse_variants import _strict_failed_source


def source_case(tmp_path):
    kwargs, expectations, _ = _strict_failed_source(tmp_path)
    root = kwargs['source_run_root']
    events = root / 'events.jsonl'
    lines = events.read_text(encoding='utf-8').splitlines(keepends=True)
    events.write_text(''.join(lines[:-1]), encoding='utf-8')
    record_path = root / 'operator-dag-run.json'
    record = json.loads(record_path.read_text())
    record['status'] = 'created'
    record_path.write_text(canonical_json(record), encoding='utf-8')
    owner = RuntimeLiveness(root, run_id=record['run_id'], phase='executing')._payload
    owner['pid'] = os.getpid()
    owner['process_started_at'] = psutil.Process().create_time() - 100
    (root / 'runtime-liveness.json').write_text(canonical_json(owner), encoding='utf-8')
    (root / '.writer.lock').write_text(canonical_json({
        'pid': owner['pid'], 'process_started_at': owner['process_started_at'], 'token': 'stale'}))
    return kwargs, expectations


def files(root):
    return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob('*') if p.is_file()}


def test_stale_pid_with_different_birth_reuses_successful_closure_read_only(tmp_path):
    kwargs, expectations = source_case(tmp_path)
    root = kwargs['source_run_root']
    before = files(root)
    result = prepare_failed_run_reuse(**kwargs)
    assert result['reuse_nodes'] == ['shared', 'model']
    assert result['source_checkpoints_by_node'] == {k: expectations[k].node_execution_id for k in ('shared', 'model')}
    assert files(root) == before
    assert EventStore(root).replay().run_status == 'running'


@pytest.mark.parametrize('issue', ['alive_owner', 'alive_writer', 'missing_owner', 'wrong_run', 'broken_lock', 'missing_identity', 'changed_owner', 'changed_chain'])
def test_interrupted_source_guard_rejects_without_source_writes(tmp_path, issue, monkeypatch):
    kwargs, _ = source_case(tmp_path)
    root = kwargs['source_run_root']
    owner_path = root / 'runtime-liveness.json'
    writer_path = root / '.writer.lock'
    owner = json.loads(owner_path.read_text())
    if issue == 'alive_owner':
        owner['process_started_at'] = psutil.Process().create_time()
    if issue == 'wrong_run':
        owner['run_id'] = 'another-run'
    owner_path.write_text(canonical_json(owner))
    if issue == 'missing_owner':
        owner_path.unlink()
    if issue == 'alive_writer':
        writer_path.write_text(canonical_json({'pid': os.getpid(), 'process_started_at': psutil.Process().create_time(), 'token': 'live'}))
    if issue == 'broken_lock':
        writer_path.write_text('{')
    if issue == 'missing_identity':
        writer_path.write_text(canonical_json({'token': 'stale'}))
    if issue == 'changed_owner':
        from research_pipeline.runtime import failed_run_reuse as module
        original = module._interrupted_source_snapshot
        count = 0
        def changed(*args):
            nonlocal count
            count += 1
            result = original(*args)
            return result if count == 1 else (result[0], {'changed': True})
        monkeypatch.setattr(module, '_interrupted_source_snapshot', changed)
    if issue == 'changed_chain':
        from dataclasses import replace
        original_replay = EventStore.replay
        count = 0
        def changed_replay(store):
            nonlocal count
            projection = original_replay(store)
            if store.root == root:
                count += 1
                if count > 1:
                    return replace(projection, chain_head='f' * 64)
            return projection
        monkeypatch.setattr(EventStore, 'replay', changed_replay)
    before = files(root)
    with pytest.raises(RuntimeIntegrityError):
        prepare_failed_run_reuse(**kwargs)
    assert files(root) == before
