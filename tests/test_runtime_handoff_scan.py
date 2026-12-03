"""成功交接的单次目录扫描及保护边界。"""
from __future__ import annotations

from pathlib import Path
import shutil
from types import SimpleNamespace

import pytest

from research_pipeline.runtime.artifact_lifecycle import AttemptArtifactLifecycle
from research_pipeline.runtime.external_artifact import ExternalArtifactStore

from test_artifact_lifecycle import _events


def _directory_handoff(tmp_path):
    root = tmp_path / "run"
    source = root / "work/attempt/outputs/value"
    (source / "nested").mkdir(parents=True)
    (source / "first.bin").write_bytes(b"first")
    (source / "nested/second.bin").write_bytes(b"second")
    external = ExternalArtifactStore(root / "external-artifacts")
    staging = external.prepare()
    shutil.copytree(source, staging / "value")
    commit = external.commit(staging, artifact_name="value", artifact_type="fixture.output")
    output = SimpleNamespace(path=source, port="value", commit={})
    _events(root)
    lifecycle = AttemptArtifactLifecycle(root, "node", "attempt", external)
    lifecycle.register_worker(output, commit, worker_exited=True)
    lifecycle.resources_accepted = True
    return root, source, external, commit, lifecycle


def test_directory_release_scans_once_and_keeps_replacement(tmp_path, monkeypatch):
    _, source, external, commit, lifecycle = _directory_handoff(tmp_path)
    scans = []
    original = Path.rglob

    def counted(path, pattern):
        if path == source:
            scans.append(path)
        return original(path, pattern)

    monkeypatch.setattr(Path, "rglob", counted)
    report = lifecycle.release(checkpoint_committed=True)
    assert (report["released_files"], report["released_bytes"]) == (2, 11)
    assert scans == [source]
    assert external.verify(commit.semantic_hash) == commit
    assert not (source / "first.bin").exists()
    assert not (source / "nested/second.bin").exists()


@pytest.mark.parametrize("marker", [".pin", ".lease", ".active"])
@pytest.mark.parametrize("kind", ["file", "directory"])
def test_nested_protection_marker_keeps_directory_payload(tmp_path, marker, kind):
    root, source, _, _, lifecycle = _directory_handoff(tmp_path)
    protected = source / "nested" / marker
    if kind == "directory":
        protected.mkdir()
    else:
        protected.write_text("protected", encoding="utf-8")
    report = lifecycle.release(checkpoint_committed=True)
    assert report["released_files"] == 0
    assert report["items"][0]["protection_reasons"] == [protected.relative_to(root).as_posix()]
    assert (source / "first.bin").read_bytes() == b"first"
    assert (source / "nested/second.bin").read_bytes() == b"second"


@pytest.mark.parametrize("change", ["missing_source", "source_size", "replacement_size"])
def test_changed_directory_handoff_keeps_remaining_source(tmp_path, change):
    _, source, external, commit, lifecycle = _directory_handoff(tmp_path)
    first = source / "first.bin"
    if change == "missing_source":
        first.unlink()
    elif change == "source_size":
        first.write_bytes(b"changed")
    else:
        (external.objects_root / commit.semantic_hash / "value/first.bin").write_bytes(b"changed")
    report = lifecycle.release(checkpoint_committed=True)
    assert report["released_files"] == 0
    assert (source / "nested/second.bin").read_bytes() == b"second"
    assert report["items"][0].get("error") or report["items"][0]["protection_reasons"]
