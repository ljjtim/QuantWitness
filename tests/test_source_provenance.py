from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
import yaml

from observation_package_support import copy_observation_package
from research_pipeline.packages import (
    ResearchPackageError,
    SourceProvenance,
    load_research_package,
    verify_package_source_provenance,
)


def test_legacy_source_is_explicitly_downgraded_to_citation_only(tmp_path: Path) -> None:
    root = copy_observation_package(tmp_path / "package")
    source_path = root / "sources" / "sources.yaml"
    payload = yaml.safe_load(source_path.read_text(encoding="utf-8"))
    payload["sources"][0].pop("provenance")
    source_path.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False), encoding="utf-8")
    package = load_research_package(root)

    result = verify_package_source_provenance(package)

    assert package.sources[0].provenance.mode == "citation_only"
    assert result["all_content_reproducible_offline"] is False
    assert result["sources"] == [{
        "source_id": "reference_paper",
        "mode": "citation_only",
        "content_reproducible_offline": False,
        "snapshot_manifest_hash": None,
    }]
    assert package.research_identity_payload(plan_hash="a" * 64)["source_provenance_hash"] == package.source_provenance_hash


def test_provenance_contract_rejects_fake_archive_and_naive_time() -> None:
    with pytest.raises(ResearchPackageError, match="不得伪装"):
        SourceProvenance("citation_only", content_digest="a" * 64)
    with pytest.raises(ResearchPackageError, match="带时区"):
        SourceProvenance(
            "archived_snapshot", "a" * 64, "application/pdf", "source_snapshot_a",
            "b" * 64, "local.import", "2026-07-18T12:00:00",
        )
    with pytest.raises(ResearchPackageError, match="安全文件 ID"):
        SourceProvenance(
            "archived_snapshot", "a" * 64, "application/pdf", "c:escape",
            "b" * 64, "local.import", "2026-07-18T12:00:00+08:00",
        )


def test_source_provenance_hash_changes_with_citation_metadata(tmp_path: Path) -> None:
    root = copy_observation_package(tmp_path / "package")
    first = load_research_package(root)
    path = root / "sources" / "sources.yaml"
    text = path.read_text(encoding="utf-8").replace(
        "模板只固化研究包结构，不代表已复刻论文结果",
        "仅用于测试的不同限制声明",
    )
    path.write_text(text, encoding="utf-8")
    second = load_research_package(root)

    assert first.source_provenance_hash != second.source_provenance_hash
    assert first.package_hash != second.package_hash


def test_hash_helper_expectation_uses_actual_bytes() -> None:
    assert hashlib.sha256("真实来源正文".encode("utf-8")).hexdigest() == "8901665df54bbf7e0cf5929794c9aae3bd320081ad20fdc70a4bfc5f22ee134c"
