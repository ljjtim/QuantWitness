"""监督轮次不决定磁盘扫描次数，边界及新范围仍真实测量。"""
from types import SimpleNamespace

import pytest

import research_pipeline.runtime.resource_governor as governor


def fixture(tmp_path, monkeypatch):
    clock = SimpleNamespace(now=10.0)
    counts = {'process': 0, 'scratch': 0}
    size = SimpleNamespace(value=7, fail=False)
    monkeypatch.setattr(governor, 'time', SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(governor.psutil, 'Process', lambda pid: SimpleNamespace(create_time=lambda: 1.))

    def processes(*args):
        counts['process'] += 1
        return 123, 2

    def scratch(roots):
        counts['scratch'] += 1
        if size.fail:
            raise OSError('measurement failed')
        return dict.fromkeys(roots, size.value)

    monkeypatch.setattr(governor, '_project_process_usage', processes)
    monkeypatch.setattr(governor, '_measure_scratch_scopes', scratch)
    return governor.ResourceUsageSampler(tmp_path), clock, counts, size


def test_repeated_polls_share_measurement_until_cadence_or_forced_boundary(tmp_path, monkeypatch):
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    observed = {}
    for index in range(50):
        clock.now = 10 + index * .02
        assert sampler.sample_project_usage(2, observed, (tmp_path,)) == (123, 2, 7)
    assert counts['scratch'] == 1
    assert 15 <= counts['process'] <= 20
    clock.now = 11.01
    sampler.sample_project_usage(2, observed, (tmp_path,))
    assert counts['scratch'] == 2
    size.value = 100
    assert sampler.sample_project_usage(2, observed, (tmp_path,), force=True)[2] == 100
    assert counts['scratch'] == 3 and sampler.peak_scratch_bytes == 100


def test_different_scope_or_finished_process_does_not_reuse_old_sizes(tmp_path, monkeypatch):
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    observed = {}
    sampler.sample_project_usage(2, observed, (tmp_path,))
    size.value = 33
    assert sampler.sample_project_usage(2, observed, (tmp_path, tmp_path/'new'))[2] == 33
    assert counts['scratch'] == 2
    sampler.sample_project_usage(None, observed, (tmp_path, tmp_path/'new'))
    assert counts['scratch'] == 3


def test_forced_last_sample_observes_growth_and_measurement_failure(tmp_path, monkeypatch):
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    observed = {}
    sampler.sample_project_usage(2, observed, (tmp_path,))
    size.value = 1000
    assert sampler.sample_project_usage(None, observed, (tmp_path,), force=True)[2] == 1000
    size.fail = True
    with pytest.raises(OSError, match='measurement failed'):
        sampler.sample_project_usage(None, observed, (tmp_path,), force=True)
    assert sampler.measurement_status == 'measurement_unavailable'


def test_child_task_boundaries_only_force_child_scope_before_node_final(tmp_path, monkeypatch):
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    scanned = []

    def scratch(roots):
        scanned.append(tuple(roots))
        return dict.fromkeys(roots, 7)

    monkeypatch.setattr(governor, '_measure_scratch_scopes', scratch)
    observed = {}
    sampler.sample_project_usage(2, observed, (tmp_path/'day1',), force=True)
    clock.now += .1
    sampler.sample_project_usage(2, observed, (tmp_path/'day2',), force=True)
    assert tmp_path in scanned[0] and scanned[1] == (tmp_path/'day2',)
    # 节点最终边界必须重新测量完整范围，即使距离前一轮不足一秒。
    monkeypatch.setattr(governor.psutil, 'Process', lambda pid: SimpleNamespace(
        pid=pid, create_time=lambda: 1., children=lambda recursive: [],
        memory_info=lambda: SimpleNamespace(rss=100)))
    sampler._sample(force_scratch=True)
    assert scanned[-1] == (tmp_path,)


def test_scope_and_batch_acceptance_share_process_reading_but_refresh_disk(tmp_path, monkeypatch):
    from research_pipeline.platform import process_resources
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    observed = {}
    sampler.sample_project_usage(2, observed, (tmp_path / 'first',), force_scratch=True)
    assert counts == {'process': 1, 'scratch': 1}
    process_resources._register_attempt_sampler(sampler)
    try:
        with process_resources._project_sampling_scope(tmp_path / 'first'):
            pass
        size.value = 19
        sampler._sample(force_scratch=True)
        assert counts == {'process': 1, 'scratch': 2}
        assert sampler.peak_scratch_bytes == 19
        sampler.sample_project_usage(2, observed, (tmp_path / 'second',), force_scratch=True)
        assert counts == {'process': 1, 'scratch': 3}
        clock.now += .051
        sampler.sample_project_usage(2, observed, (tmp_path / 'second',))
        assert counts['process'] == 2
    finally:
        process_resources._unregister_attempt_sampler(sampler)


def test_new_worker_birth_and_final_exit_force_real_measurement(tmp_path, monkeypatch):
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    birth = SimpleNamespace(value=1.)
    monkeypatch.setattr(governor.psutil, 'Process', lambda pid: SimpleNamespace(create_time=lambda: birth.value))
    observed = {}
    sampler.sample_project_usage(2, observed, (tmp_path,))
    birth.value = 2.
    sampler.sample_project_usage(2, observed, (tmp_path,))
    assert counts['process'] == 2
    sampler.sample_project_usage(None, observed, (tmp_path,), force=True)
    assert counts['process'] == 3
    sampler.sample_project_usage(None, observed, (tmp_path,), force=True)
    assert counts['process'] == 4


def test_overlapping_threads_share_one_real_reading(tmp_path, monkeypatch):
    import threading
    sampler, clock, counts, size = fixture(tmp_path, monkeypatch)
    observed = {}
    readings = []
    barrier = threading.Barrier(8)
    def read():
        barrier.wait()
        readings.append(sampler.sample_project_usage(2, observed, (tmp_path,)))
    threads = [threading.Thread(target=read) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=2)
        assert not thread.is_alive()
    assert readings == [(123, 2, 7)] * 8
    assert counts == {'process': 1, 'scratch': 1}
