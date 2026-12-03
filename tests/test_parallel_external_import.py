"""正式spawn的只读来源导入与采样退出。"""
from pathlib import Path
import json

from research_pipeline.runtime import RuntimeNodeOutputs, RuntimeNodeValue
from research_pipeline.runtime.external_artifact import ExternalArtifactStore, ExternalArtifactCommit
from research_pipeline.runtime.dag_parallel import DagUsageSampler
from test_runtime_dag_parallel import _node, _service, _run, no_database


def _import_adapter(context):
    source = ExternalArtifactStore(context.environment["source"], create=False)
    commit = ExternalArtifactCommit.from_dict(context.environment["commit"])
    imported = context.external_store.import_verified(source, commit)
    return RuntimeNodeOutputs.single(RuntimeNodeValue.external(imported))


def test_real_spawn_import_keeps_source_and_identity(tmp_path, monkeypatch):
    source = ExternalArtifactStore(tmp_path / "source")
    staging = source.prepare()
    (staging / "payload.json").write_text("original", encoding="utf-8")
    commit = source.commit(staging, artifact_name="out", artifact_type="fixture.value")
    before = {str(p.relative_to(source.root)): p.read_bytes()
              for p in source.root.rglob("*") if p.is_file()}
    nodes = (_node("import"),)
    service = _service(monkeypatch, nodes)
    for definition in service._definitions.values():
        definition.runtime_adapter_ref.module_name = __name__
        definition.runtime_adapter_ref.symbol_name = "_import_adapter"
    result = _run(service, tmp_path / "run", nodes, workers=1,
                  environment={"source": str(source.root), "commit": commit.to_dict()})
    assert result["status"] == "succeeded"
    target = ExternalArtifactStore(tmp_path / "run/external-artifacts", create=False)
    assert target.verify(commit.semantic_hash) == commit
    assert {str(p.relative_to(source.root)): p.read_bytes()
            for p in source.root.rglob("*") if p.is_file()} == before


def test_dag_sampler_exit_accepts_forced_scratch_sample(tmp_path):
    with DagUsageSampler(tmp_path) as sampler:
        (tmp_path / "payload").write_bytes(b"12345")
    assert sampler.peak_scratch_bytes >= 5
    assert not sampler._thread.is_alive()


def test_dag_sampler_uses_shared_descendant_ownership(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from research_pipeline.runtime import dag_parallel
    class Process:
        next_pid = 1
        def __init__(self):
            self.pid = Process.next_pid
            Process.next_pid += 1
        def create_time(self):
            return 1.
        def is_running(self):
            return True
        def memory_info(self):
            return SimpleNamespace(rss=10)
        def children(self, **kwargs):
            raise AssertionError("不得使用直接递归PPID归属")
    root, child = Process(), Process()
    observed = []
    def descendants(process):
        observed.append(process)
        return [child]
    monkeypatch.setattr(dag_parallel, "_owned_process_descendants", descendants)
    sampler = DagUsageSampler(tmp_path)
    sampler.process = root
    sampler._sample(force_scratch=True)
    assert observed == [root]
    assert sampler.peak_rss_bytes == 20
    assert sampler.max_processes == 2
