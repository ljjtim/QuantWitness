from __future__ import annotations

import json
import re
from pathlib import Path

from research_pipeline.cli.parser import FINAL_COMMANDS


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PIPELINE_ROOT = REPOSITORY_ROOT / "research_pipeline"
MANIFEST_PATH = PIPELINE_ROOT / "src" / "research_pipeline" / "capabilities.json"
TABLE_START = "<!-- CAPABILITIES_TABLE:START -->"
TABLE_END = "<!-- CAPABILITIES_TABLE:END -->"
DESCRIPTOR_FIELDS = {
    "id",
    "state",
    "commands",
    "required_inputs",
    "implementation_anchors",
    "verification_anchors",
    "evidence_level",
    "trust_level",
    "notes",
}


def _load_manifest() -> dict[str, object]:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def _resolve_anchor(anchor: str) -> tuple[Path, str | None]:
    relative_path, separator, symbol = anchor.partition("::")
    path = (REPOSITORY_ROOT / relative_path).resolve()
    assert path.is_relative_to(REPOSITORY_ROOT.resolve())
    assert path.is_file(), anchor
    return path, symbol if separator else None


def _render_table(manifest: dict[str, object]) -> str:
    rows = [
        "| capability | 状态 | 命令 | 证据 / 信任 | 边界说明 |",
        "| --- | --- | --- | --- | --- |",
    ]
    for item in manifest["capabilities"]:
        values = (
            f"`{item['id']}`",
            f"`{item['state']}`",
            "<br>".join(f"`{command}`" for command in item["commands"]),
            f"`{item['evidence_level']}` / `{item['trust_level']}`",
            item["notes"],
        )
        rows.append("| " + " | ".join(value.replace("|", "\\|") for value in values) + " |")
    return "\n".join(rows)


def _extract_table(document: Path) -> str:
    text = document.read_text(encoding="utf-8")
    assert text.count(TABLE_START) == 1
    assert text.count(TABLE_END) == 1
    return text.split(TABLE_START, 1)[1].split(TABLE_END, 1)[0].strip()


def test_manifest_schema_commands_and_anchors_are_closed() -> None:
    manifest = _load_manifest()
    assert set(manifest) == {"contract_version", "states", "capabilities"}
    assert manifest["contract_version"] == "research-capability-manifest-v1"
    assert set(manifest["states"]) == {"planned", "local_only", "sealed"}

    capabilities = manifest["capabilities"]
    ids = [item["id"] for item in capabilities]
    assert ids == list(dict.fromkeys(ids))
    assert all(re.fullmatch(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+", item_id) for item_id in ids)

    for item in capabilities:
        assert set(item) == DESCRIPTOR_FIELDS
        assert item["state"] in manifest["states"]
        assert item["commands"] and all(isinstance(value, str) and value for value in item["commands"])
        assert all(isinstance(value, str) and value for value in item["required_inputs"])
        assert isinstance(item["notes"], str) and item["notes"]

        if item["state"] != "planned":
            assert item["implementation_anchors"]
            assert item["verification_anchors"]
            for command in item["commands"]:
                assert command.split()[0] in FINAL_COMMANDS

        for anchor in item["implementation_anchors"] + item["verification_anchors"]:
            path, symbol = _resolve_anchor(anchor)
            if symbol:
                assert re.search(rf"\b{re.escape(symbol)}\b", path.read_text(encoding="utf-8")), anchor

    minute_complete = next(
        item for item in capabilities if item["id"] == "minute_line.complete"
    )
    assert "冻结交易日历与逐证券历史规则" in minute_complete["required_inputs"]
    assert "已准入策略bundle及冻结LEAN安装" in minute_complete["required_inputs"]


def test_sealed_and_local_acceptance_claims_have_matching_machine_evidence() -> None:
    manifest = _load_manifest()
    for item in manifest["capabilities"]:
        acceptance_payloads = []
        for anchor in item["verification_anchors"]:
            path, symbol = _resolve_anchor(anchor)
            if path.suffix == ".json" and symbol is None:
                acceptance_payloads.append(json.loads(path.read_text(encoding="utf-8")))

        if item["state"] == "sealed":
            assert item["evidence_level"] == "sealed_release_acceptance"
            assert item["trust_level"] == "sealed"
            assert any(payload.get("status") == "pass" for payload in acceptance_payloads)
        elif item["state"] == "local_only" and acceptance_payloads:
            assert any(
                payload.get("status") == "pass" and payload.get("scope") == "local_only"
                for payload in acceptance_payloads
            )
        else:
            assert item["state"] != "planned" or not acceptance_payloads


def test_readme_table_matches_manifest_and_docs_index_identifies_capability_source() -> None:
    expected = _render_table(_load_manifest())
    assert _extract_table(PIPELINE_ROOT / "README.md") == expected
    index = (PIPELINE_ROOT / "docs" / "index.md").read_text(encoding="utf-8")
    assert "能力以当前 capabilities 命令和机器清单为准" in index
    assert "local_only 表示已记录的本地适用范围" in index
