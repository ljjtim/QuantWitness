"""可信本地链接不改变工件内容合同，真实路径越界仍拒绝。"""

import os
from pathlib import Path
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane.errors import SnapshotIntegrityError
from research_pipeline.results.artifact_reader import ExternalArtifactReader
from research_pipeline.results.errors import ResultContractError
from research_pipeline.runtime.external_artifact import ExternalArtifactStore


def _create_directory_link(link: Path, target: Path) -> None:
    if os.name == "nt":
        escaped_link = str(link).replace("'", "''")
        escaped_target = str(target).replace("'", "''")
        command = (
            f"New-Item -ItemType Junction -Path '{escaped_link}' "
            f"-Target '{escaped_target}' | Out-Null"
        )
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            pytest.fail(
                f"Windows junction 创建失败，退出码 {result.returncode}: "
                f"{result.stdout.strip()} {result.stderr.strip()}"
            )
        return
    link.symlink_to(target, target_is_directory=True)


def _remove_directory_link(path: Path) -> None:
    if os.name == "nt":
        path.rmdir()
    else:
        path.unlink()


def test_external_artifact_hardlinks_are_verified_and_copied_by_content(tmp_path):
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    table_path = staging / "rows.parquet"
    pq.write_table(pa.table({"value": [1., 2.]}), table_path)
    (staging / "note.json").write_bytes(b'{"ok":true}')
    alias = tmp_path / "deduplicated.parquet"
    os.link(table_path, alias)
    commit = store.commit(staging, artifact_name="rows", artifact_type="research.statistics.v1")
    root = store.objects_root / commit.semantic_hash
    os.link(root / "manifest.json", tmp_path / "manifest-alias.json")
    assert store.verify(commit.semantic_hash) == commit
    reader = ExternalArtifactReader(store.root)
    snapshot = reader.verify(commit.semantic_hash)
    assert reader.read_parquet(snapshot, "rows.parquet")["value"].to_pylist() == [1., 2.]
    assert reader.read_bytes(snapshot, "note.json") == b'{"ok":true}'
    reader.copy_file(snapshot, "rows.parquet", tmp_path / "copied.parquet")
    assert not (tmp_path / "copied.parquet").samefile(alias)
    assert pq.read_table(tmp_path / "copied.parquet").num_rows == 2
    store_alias = tmp_path / "external-alias"
    _create_directory_link(store_alias, store.root)
    try:
        aliased_reader = ExternalArtifactReader(store_alias)
        assert aliased_reader.verify(commit.semantic_hash) == snapshot
    finally:
        _remove_directory_link(store_alias)
    with alias.open("ab") as handle:
        handle.write(b"changed")
    with pytest.raises(ResultContractError, match="hash 漂移"):
        reader.read_parquet(snapshot, "rows.parquet")
    assert pq.read_table(tmp_path / "copied.parquet").num_rows == 2


def test_result_copy_falls_back_when_hardlinks_cross_volumes(tmp_path, monkeypatch):
    import errno

    monkeypatch.delenv("QUANTWITNESS_STRICT_AUDIT", raising=False)
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    (staging / "value.txt").write_text("sealed", encoding="utf-8")
    commit = store.commit(staging, artifact_name="payload", artifact_type="example.v1")
    reader = ExternalArtifactReader(store.root)
    snapshot = reader.inspect(commit.semantic_hash)
    source = store.objects_root / commit.semantic_hash / "value.txt"
    target = tmp_path / "result.txt"

    def cross_volume(*_args):
        raise OSError(errno.EXDEV, "跨卷")

    monkeypatch.setattr(os, "link", cross_volume)
    reader.copy_file(snapshot, "value.txt", target)

    assert not target.samefile(source)
    assert target.read_bytes() == b"sealed"
    assert source.stat().st_mode & 0o222


def test_external_artifact_walks_contained_junction_with_logical_manifest_paths(tmp_path):
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    target = staging / "data"
    target.mkdir()
    pq.write_table(pa.table({"value": [3.]}), target / "part.parquet")
    alias = staging / "alias"
    _create_directory_link(alias, target)
    try:
        files, schemas, rows = store._inspect(staging, exclude_root_control_files=True)
        assert set(files) == set(schemas) == set(rows) == {"data/part.parquet", "alias/part.parquet"}
        assert files["data/part.parquet"] == files["alias/part.parquet"]
        commit = store.commit(staging, artifact_name="rows", artifact_type="research.statistics.v1")
        assert not staging.exists()
        reader = ExternalArtifactReader(store.root)
        snapshot = reader.verify(commit.semantic_hash)
        assert reader.read_parquet(snapshot, "alias/part.parquet")["value"].to_pylist() == [3.]
        assert reader.read_parquet(snapshot, "data/part.parquet")["value"].to_pylist() == [3.]
    finally:
        if alias.exists():
            _remove_directory_link(alias)


def test_external_artifact_rejects_real_directory_escape(tmp_path):
    store = ExternalArtifactStore(tmp_path / "external")
    staging = store.prepare()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "payload.json").write_text("{}", encoding="utf-8")
    alias = staging / "alias"
    _create_directory_link(alias, outside)
    try:
        with pytest.raises(SnapshotIntegrityError, match="越出"):
            store.commit(staging, artifact_name="rows", artifact_type="research.statistics.v1")
    finally:
        _remove_directory_link(alias)
