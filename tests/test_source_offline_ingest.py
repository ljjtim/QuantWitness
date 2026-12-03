from __future__ import annotations

import hashlib
import json
import socket
from pathlib import Path

import pytest

from observation_package_support import copy_observation_package
from research_pipeline.cli import main
import research_pipeline.packages.source_provenance as provenance_module
from research_pipeline.packages import (
    ResearchPackageError,
    ingest_source_snapshot,
    load_research_package,
    verify_package_source_provenance,
)
from research_pipeline.data_plane import SnapshotIntegrityError


def _fixture(tmp_path: Path) -> tuple[Path, Path, Path]:
    package = copy_observation_package(tmp_path / "package")
    input_root = tmp_path / "input"
    archive = tmp_path / "archive"
    input_root.mkdir()
    archive.mkdir()
    (input_root / "paper.pdf").write_bytes(b"%PDF-1.7\nactual archived source bytes\n")
    return package, input_root, archive


def _ingest(package: Path, input_root: Path, archive: Path) -> dict[str, object]:
    return ingest_source_snapshot(
        package_root=package,
        source_id="reference_paper",
        input_root=input_root,
        input_file="paper.pdf",
        archive_root=archive,
        media_type="application/pdf",
        importer_id="tests.local_import",
        imported_at="2026-07-18T12:00:00+08:00",
    )


def test_offline_ingest_hashes_real_bytes_and_updates_package(tmp_path: Path, monkeypatch) -> None:
    package_root, input_root, archive = _fixture(tmp_path)

    def forbid_network(*args, **kwargs):
        raise AssertionError("离线导入不允许创建网络连接")

    monkeypatch.setattr(socket, "socket", forbid_network)
    result = _ingest(package_root, input_root, archive)
    package = load_research_package(package_root)
    source = package.sources[0]
    expected = hashlib.sha256((input_root / "paper.pdf").read_bytes()).hexdigest()

    assert result["content_digest"] == expected
    assert source.content_hash == expected
    assert source.provenance.content_digest == expected
    assert source.provenance.mode == "archived_snapshot"
    assert verify_package_source_provenance(package, archive)["all_content_reproducible_offline"] is True


def test_snapshot_content_tampering_fails_closed(tmp_path: Path) -> None:
    package_root, input_root, archive = _fixture(tmp_path)
    result = _ingest(package_root, input_root, archive)
    snapshot = archive / str(result["snapshot_artifact_id"]) / "snapshot.bin"
    snapshot.write_bytes(b"tampered")

    with pytest.raises(ResearchPackageError, match="正文已被篡改"):
        verify_package_source_provenance(load_research_package(package_root), archive)


def test_snapshot_manifest_tampering_fails_closed(tmp_path: Path) -> None:
    package_root, input_root, archive = _fixture(tmp_path)
    result = _ingest(package_root, input_root, archive)
    manifest = archive / str(result["snapshot_artifact_id"]) / "manifest.json"
    manifest.write_text(manifest.read_text(encoding="utf-8").replace("application/pdf", "text/plain"), encoding="utf-8")

    with pytest.raises(ResearchPackageError, match="manifest hash"):
        verify_package_source_provenance(load_research_package(package_root), archive)


def test_archived_package_requires_archive_root(tmp_path: Path) -> None:
    package_root, input_root, archive = _fixture(tmp_path)
    _ingest(package_root, input_root, archive)

    with pytest.raises(ResearchPackageError, match="必须提供来源归档根"):
        verify_package_source_provenance(load_research_package(package_root))


def test_offline_ingest_rejects_path_escape_and_overlap(tmp_path: Path) -> None:
    package_root, input_root, archive = _fixture(tmp_path)
    outside = tmp_path / "outside.pdf"
    outside.write_bytes(b"outside")

    with pytest.raises(SnapshotIntegrityError, match="越出"):
        ingest_source_snapshot(
            package_root=package_root,
            source_id="reference_paper",
            input_root=input_root,
            input_file=outside,
            archive_root=archive,
            media_type="application/pdf",
            importer_id="tests.local_import",
        )
    with pytest.raises(SnapshotIntegrityError, match="路径角色冲突"):
        ingest_source_snapshot(
            package_root=package_root,
            source_id="reference_paper",
            input_root=input_root,
            input_file="paper.pdf",
            archive_root=package_root,
            media_type="application/pdf",
            importer_id="tests.local_import",
        )


def test_import_refuses_implicit_overwrite(tmp_path: Path) -> None:
    package_root, input_root, archive = _fixture(tmp_path)
    _ingest(package_root, input_root, archive)

    with pytest.raises(ResearchPackageError, match="已经是 archived_snapshot"):
        _ingest(package_root, input_root, archive)


def test_source_import_cli_and_lint_require_the_same_archive(tmp_path: Path, capsys) -> None:
    package_root, input_root, archive = _fixture(tmp_path)
    command = [
        "package", "source-import", "--package", str(package_root),
        "--source-id", "reference_paper", "--input-root", str(input_root),
        "--input-file", "paper.pdf", "--archive-root", str(archive),
        "--media-type", "application/pdf", "--importer-id", "tests.cli",
        "--imported-at", "2026-07-18T12:00:00+08:00", "--json",
    ]
    assert main(command) == 0
    imported = json.loads(capsys.readouterr().out)
    assert imported["status"] == "pass"
    assert imported["data"]["next_command_argv"] == [
        "python", "-m", "research_pipeline", "package", "lint",
        "--package", str(package_root),
        "--source-archive-root", str(archive),
        "--json",
    ]
    assert "<" not in imported["data"]["next_command"]

    assert main(["package", "lint", "--package", str(package_root), "--json"]) == 1
    assert "必须提供来源归档根" in capsys.readouterr().out
    assert main([
        "package", "lint", "--package", str(package_root),
        "--source-archive-root", str(archive), "--json",
    ]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["data"]["source_verification"]["all_content_reproducible_offline"] is True


def test_package_update_failure_keeps_citation_only(tmp_path: Path, monkeypatch) -> None:
    package_root, input_root, archive = _fixture(tmp_path)

    def fail_update(*args, **kwargs):
        raise ResearchPackageError("simulated package update failure")

    monkeypatch.setattr(provenance_module, "_replace_source_declaration", fail_update)
    with pytest.raises(ResearchPackageError, match="simulated"):
        _ingest(package_root, input_root, archive)

    assert load_research_package(package_root).sources[0].provenance.mode == "citation_only"
