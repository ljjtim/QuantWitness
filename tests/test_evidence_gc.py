from __future__ import annotations

from dataclasses import replace
import os

import pytest

from research_pipeline.operations import (
    ArtifactGcError,
    GcCandidate,
    apply_artifact_gc,
    plan_artifact_gc,
    purge_artifact_quarantine,
)
from research_pipeline.platform.canonical import typed_canonical_hash


def _old_dir(root, category: str, name: str, *, marker: str | None = None):
    path = root / category / name
    path.mkdir(parents=True)
    if marker:
        (path / marker).write_text("protected", encoding="utf-8")
    os.utime(path, ns=(1, 1))
    return path


def test_gc_dry_run_and_apply_quarantine_only_known_unprotected_paths(tmp_path) -> None:
    candidate = _old_dir(tmp_path, "staging", "old")
    protected = _old_dir(tmp_path, "cache", "pinned", marker=".pin")
    result = tmp_path / "results" / "bundle"
    result.mkdir(parents=True)
    now_ns = 10_000_000_001
    plan = plan_artifact_gc(tmp_path, ttl_seconds=1, now_ns=now_ns)
    assert candidate.exists() and protected.exists() and result.exists()
    assert [item.relative_path for item in plan.candidates] == ["staging/old"]
    quarantined = apply_artifact_gc(plan, root=tmp_path)
    assert not candidate.exists()
    assert protected.exists() and result.exists()
    assert len(quarantined) == 1 and quarantined[0].startswith("quarantine/staging-old-")
    quarantined_path = tmp_path / quarantined[0]
    os.utime(quarantined_path, ns=(1, 1))
    assert purge_artifact_quarantine(tmp_path, ttl_seconds=1, now_ns=now_ns) == quarantined
    assert quarantined_path.exists()
    purge_artifact_quarantine(tmp_path, ttl_seconds=1, now_ns=now_ns, apply=True)
    assert not quarantined_path.exists()


def test_gc_rejects_unknown_file_path_escape_changed_protection_and_lock(tmp_path) -> None:
    (tmp_path / "staging").mkdir()
    (tmp_path / "staging" / "unknown.txt").write_text("x", encoding="utf-8")
    with pytest.raises(ArtifactGcError, match="不明文件"):
        plan_artifact_gc(tmp_path, ttl_seconds=0, now_ns=10)
    (tmp_path / "staging" / "unknown.txt").unlink()
    candidate = _old_dir(tmp_path, "staging", "old")
    plan = plan_artifact_gc(tmp_path, ttl_seconds=0, now_ns=10)
    escaped_candidates = (GcCandidate("staging", "../results", 10),)
    escaped_hash = typed_canonical_hash({"root": plan.root, "ttl_seconds": plan.ttl_seconds, "created_at_ns": plan.created_at_ns, "candidates": [item.__dict__ for item in escaped_candidates]})
    escaped = replace(plan, candidates=escaped_candidates, plan_hash=escaped_hash)
    with pytest.raises(ArtifactGcError, match="路径逃逸"):
        apply_artifact_gc(escaped, root=tmp_path)
    (candidate / ".active").write_text("1", encoding="utf-8")
    with pytest.raises(ArtifactGcError, match="受到保护"):
        apply_artifact_gc(plan, root=tmp_path)
    (candidate / ".active").unlink()
    (tmp_path / ".gc.lock").write_text("busy", encoding="utf-8")
    with pytest.raises(ArtifactGcError, match="活动执行者"):
        apply_artifact_gc(plan, root=tmp_path)
