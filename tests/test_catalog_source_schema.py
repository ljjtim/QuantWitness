from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from research_pipeline.catalog import (
    CatalogParseError,
    catalog_schema_bundle,
    load_contract_payload,
    load_declarative_catalog,
)
from research_pipeline.platform import typed_canonical_hash


def test_strict_loader_rejects_unknown_fields_and_implicit_shape():
    payload = {
        "kind": "policy",
        "policy_id": "drift.strict.v1",
        "policy_version": 1,
        "policy_type": "schema_drift",
        "rules": {"unknown": "reject"},
        "mystery": True,
    }
    with pytest.raises(CatalogParseError, match="未知字段"):
        load_contract_payload(payload)


def test_schema_bundle_is_strict_and_complete():
    bundle = catalog_schema_bundle()
    assert set(bundle) == {"approval", "binding", "coverage_baseline", "dataset", "field", "field_family", "policy", "source_manifest", "transform"}
    assert all(schema["additionalProperties"] is False for schema in bundle.values())
    assert bundle["field"]["properties"]["field_id"] == {"type": "string"}
    assert bundle["field"]["properties"]["nullable"] == {"type": "boolean"}
    assert bundle["field"]["properties"]["frequency_scope"] == {
        "type": "array",
        "items": {"type": "string"},
    }


def test_loader_builds_policy_contract():
    item = load_contract_payload({
        "kind": "policy",
        "policy_id": "drift.strict.v1",
        "policy_version": 1,
        "policy_type": "schema_drift",
        "rules": {"missing_column": "reject"},
    })
    assert item.policy_id == "drift.strict.v1"


def test_formal_loader_rejects_string_boolean():
    with pytest.raises(CatalogParseError, match="nullable 必须是 boolean"):
        load_contract_payload(
            {
                "kind": "field",
                "field_id": "bad_bool",
                "logical_name": "fixture.bad_bool",
                "field_version": 1,
                "data_type": "float64",
                "semantic_type": "factor_score",
                "unit": "dimensionless",
                "nullable": "false",
                "availability_policy": "available.fixture.v1",
                "frequency_scope": ["daily"],
                "instrument_scope": ["equity"],
            }
        )


def test_source_bundle_approval_binds_the_exact_declarative_payload(
    tmp_path: Path,
) -> None:
    definition_payload = {
        "bundle_version": "catalog-bundle-v1",
        "coverage_slots": [
            {
                "slot_id": "demo",
                "decision": "blocked",
                "target_ids": ["demo.dataset"],
            }
        ],
        "policies": [],
        "datasets": [],
        "numbered_families": [],
        "named_families": [],
        "derived_fields": [],
        "transforms": [],
    }
    definition = tmp_path / "factor_database.yaml"
    definition.write_text(
        yaml.safe_dump(definition_payload, sort_keys=False),
        encoding="utf-8",
    )
    approval = tmp_path / "approvals.yaml"
    approval.write_text(
        yaml.safe_dump(
            {
                "approval_version": "catalog-approvals-v1",
                "decisions": [
                    {
                        "target_kind": "source_bundle",
                        "target_id": definition.name,
                        "target_hash": typed_canonical_hash(definition_payload),
                        "decision": "approved",
                        "reason": "测试声明源整体审批",
                        "evidence_refs": ["test"],
                        "decided_by": "test",
                        "decided_at": "2026-09-17T00:00:00Z",
                        "contract_version": "catalog-contract-v2",
                    }
                ],
            },
            sort_keys=False,
            allow_unicode=True,
        ),
        encoding="utf-8",
    )

    loaded = load_declarative_catalog((definition,), approval_path=approval)
    assert loaded.decisions[0].target_kind == "source_bundle"

    definition_payload["policies"] = [
        {
            "policy_id": "available.test.v1",
            "policy_type": "availability",
            "rules": {"available_after": "next_session_open"},
        }
    ]
    definition.write_text(
        yaml.safe_dump(definition_payload, sort_keys=False),
        encoding="utf-8",
    )
    with pytest.raises(CatalogParseError, match="source_bundle hash 不匹配"):
        load_declarative_catalog((definition,), approval_path=approval)
