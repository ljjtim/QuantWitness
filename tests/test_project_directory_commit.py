"""项目目录工件的单端口提交与文件闭合。"""

from __future__ import annotations

from pathlib import Path

import pytest
import pyarrow as pa
import pyarrow.parquet as pq

from research_pipeline.extensions import ExtensionError, ProjectDirectoryCommit
from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.runtime.project_operator_runtime import ProjectWorkerOutput
from research_pipeline.runtime.project_operator_worker import (
    _normalize_commits,
    _verify_output_closure,
)
from research_pipeline.runtime.project_output import ProjectOutputRoot


def _directory_commit(
    root: Path,
    *,
    publish_at_artifact_root: bool = False,
) -> dict[str, object]:
    output = ProjectOutputRoot(root)
    directory = output / "risk"
    directory.mkdir(parents=True)
    pq.write_table(pa.table({"asset": ["stock-a"]}), directory / "exposures.parquet")
    pq.write_table(pa.table({"metric": ["periods"], "value": [1]}), directory / "metrics.parquet")
    return output.commit_directory(
        port="risk",
        artifact_type="research.statistics.v1",
        relative_path="risk",
        files=("exposures.parquet", "metrics.parquet"),
        publish_at_artifact_root=publish_at_artifact_root,
    )


def test_directory_commit_keeps_two_files_in_one_external_artifact(tmp_path):
    output = tmp_path / "outputs"
    commit = _directory_commit(output)
    parsed, = _normalize_commits(commit)
    _verify_output_closure(output, (parsed,))
    external = ExternalArtifactStore(tmp_path / "external")
    stored = ProjectNodeRunner._commit_project_worker_output(
        external,
        ProjectWorkerOutput("risk", "research.statistics.v1", output / "risk", commit),
    )
    assert {path.removeprefix("risk/") for path in stored.files} == {
        "exposures.parquet", "metrics.parquet",
    }
    assert external.verify(stored.semantic_hash) == stored


def test_directory_commit_can_publish_files_at_external_artifact_root(tmp_path):
    output = tmp_path / "outputs"
    commit = _directory_commit(output, publish_at_artifact_root=True)
    parsed, = _normalize_commits(commit)
    _verify_output_closure(output, (parsed,))
    external = ExternalArtifactStore(tmp_path / "external")
    stored = ProjectNodeRunner._commit_project_worker_output(
        external,
        ProjectWorkerOutput("risk", "research.statistics.v1", output / "risk", commit),
    )
    assert set(stored.files) == {"exposures.parquet", "metrics.parquet"}
    assert external.verify(stored.semantic_hash) == stored


def test_directory_commit_rejects_missing_or_changed_file(tmp_path):
    output = tmp_path / "outputs"
    commit = _directory_commit(output)
    with pytest.raises(ValueError, match="file_closure"):
        ProjectOutputRoot(output).commit_directory(
            port="risk", artifact_type="research.statistics.v1",
            relative_path="risk", files=("metrics.parquet",),
        )
    parsed = ProjectDirectoryCommit.from_dict(commit)
    (output / "risk" / "metrics.parquet").write_bytes(b"changed")
    with pytest.raises(ValueError, match="commit_mismatch"):
        _verify_output_closure(output, (parsed,))


def test_directory_commit_rejects_path_escape(tmp_path):
    commit = _directory_commit(tmp_path / "outputs")
    commit["files"][0]["relative_path"] = "../outside.parquet"
    with pytest.raises(ExtensionError, match="安全相对路径"):
        ProjectDirectoryCommit.from_dict(commit)


@pytest.mark.parametrize(
    "name",
    ("manifest.json", "Manifest.json", "COMMITTED", "committed"),
)
def test_root_directory_commit_rejects_external_control_files(tmp_path, name):
    output = ProjectOutputRoot(tmp_path / "outputs")
    directory = output / "statistics"
    directory.mkdir(parents=True)
    (directory / name).write_text("project-content", encoding="utf-8")
    with pytest.raises(ValueError, match="control_file_reserved"):
        output.commit_directory(
            port="statistics",
            artifact_type="research.statistics.v1",
            relative_path="statistics",
            files=(name,),
            publish_at_artifact_root=True,
        )


@pytest.mark.parametrize(
    "name",
    ("manifest.json", "Manifest.json", "COMMITTED", "committed"),
)
def test_directory_commit_contract_rejects_root_control_files(name):
    with pytest.raises(ExtensionError, match="控制文件"):
        ProjectDirectoryCommit.from_dict({
            "port": "statistics",
            "artifact_type": "research.statistics.v1",
            "relative_path": "statistics",
            "files": [{
                "relative_path": name,
                "content_hash": "a" * 64,
                "byte_size": 1,
            }],
            "publish_at_artifact_root": True,
        })


def test_directory_commit_contract_allows_nested_control_filename():
    commit = ProjectDirectoryCommit.from_dict({
        "port": "statistics",
        "artifact_type": "research.statistics.v1",
        "relative_path": "statistics",
        "files": [{
            "relative_path": "support/manifest.json",
            "content_hash": "a" * 64,
            "byte_size": 1,
        }],
        "publish_at_artifact_root": True,
    })
    assert commit.files[0]["relative_path"] == "support/manifest.json"
