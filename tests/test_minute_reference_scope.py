from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from research_pipeline.catalog import compile_catalog
from synthetic_catalog_fixture import load_synthetic_declarative_catalog as load_default_declarative_catalog
from research_pipeline.domain import (
    load_minute_rule_snapshot_bundle,
    load_session_policy_bundle,
)
from research_pipeline.platform import (
    MINUTE_CAPABILITY_REQUIRED_CONSUMERS,
    MINUTE_INTERVALS,
    MinuteCapabilityManifest,
    MinuteCapabilityManifestError,
    load_minute_capability_manifest,
)
from research_pipeline.platform.canonical import typed_canonical_hash


ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = (
    ROOT
    / "src/research_pipeline/platform/minute_capabilities/"
    "minute_capability_manifest.v3.json"
)
INVENTORY_PATH = MANIFEST_PATH.with_name("minute_inventory.v3.json")


def _payload() -> dict[str, object]:
    value = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def _manifest() -> MinuteCapabilityManifest:
    return load_minute_capability_manifest()


def _resign(payload: dict[str, object]) -> None:
    body = {key: value for key, value in payload.items() if key != "manifest_hash"}
    payload["manifest_hash"] = typed_canonical_hash(body)


def test_manifest_locks_asset_coverage_without_package_identity_or_order() -> None:
    manifest = _manifest()
    assert manifest.manifest_hash == (
        "5f8e1e55f75d53d73a62018612050f4c4434e03c1174c60dc3b1c9cd3c69e838"
    )
    assert manifest.revision == 3
    assert manifest.required_consumers == MINUTE_CAPABILITY_REQUIRED_CONSUMERS
    assert {item.instrument.asset_class for item in manifest.coverages} == {
        "cn_stock", "cn_etf", "cn_index", "cn_future"
    }
    assert all(item.required_intervals == MINUTE_INTERVALS for item in manifest.coverages)
    raw = MANIFEST_PATH.read_text(encoding="utf-8")
    assert "package_id" not in raw
    assert "minute.stock.session_reference" not in raw


def test_manifest_requires_declared_asset_coverage_but_allows_new_coverage_rows() -> None:
    payload = _payload()
    payload["coverages"] = [item for item in payload["coverages"] if item["instrument"]["asset_class"] != "cn_index"]
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="缺少"):
        MinuteCapabilityManifest.from_dict(payload)

    payload = _payload()
    extra = deepcopy(payload["coverages"][0])
    extra["coverage_id"] = "cn_etf.159919_xshe.raw"
    extra["instrument"]["instrument_id"] = "159919.XSHE"
    extra["instrument"]["observation"]["instrument_id"] = "159919.XSHE"
    payload["coverages"].append(extra)
    payload["coverages"] = sorted(payload["coverages"], key=lambda item: item["coverage_id"])
    _resign(payload)
    expanded = MinuteCapabilityManifest.from_dict(payload)
    assert len(expanded.coverages) == 13


def test_manifest_selection_cannot_read_strategy_outputs() -> None:
    payload = _payload()
    payload["coverages"][0]["instrument"]["observation"]["strategy_return"] = 9.99
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="禁止读取策略收益"):
        MinuteCapabilityManifest.from_dict(payload)

    source = (ROOT / "src/research_pipeline/platform/minute_reference.py").read_text(
        encoding="utf-8"
    )
    assert "import duckdb" not in source
    assert "research_pipeline.research" not in source
    assert "research_pipeline.simulation" not in source


def test_manifest_rejects_non_raw_index_execution_and_continuous_future() -> None:
    payload = _payload()
    stock = next(
        item for item in payload["coverages"]
        if item["instrument"]["asset_class"] == "cn_stock"
    )
    stock["instrument"]["adjustment_mode"] = "post"
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="只允许 raw"):
        MinuteCapabilityManifest.from_dict(payload)

    payload = _payload()
    index = next(
        item for item in payload["coverages"]
        if item["instrument"]["asset_class"] == "cn_index"
    )
    index["instrument"]["role"] = "tradable"
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="指数不能"):
        MinuteCapabilityManifest.from_dict(payload)

    payload = _payload()
    future = next(
        item for item in payload["coverages"]
        if item["instrument"]["asset_class"] == "cn_future"
    )
    future["instrument"]["instrument_id"] = "AG8888.XSGE"
    future["instrument"]["observation"]["instrument_id"] = "AG8888.XSGE"
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="实际到期合约"):
        MinuteCapabilityManifest.from_dict(payload)


def test_manifest_hash_inventory_and_consumer_bindings_are_closed(tmp_path: Path) -> None:
    manifest = _manifest()
    assert MinuteCapabilityManifest.from_dict(manifest.to_dict()) == manifest
    assert hashlib.sha256(INVENTORY_PATH.read_bytes()).hexdigest() == (
        manifest.inventory_evidence_hash
    )
    evidence = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))
    assert evidence["database_read_only"] is True
    assert evidence["source_stat_unchanged"] is True
    identities = {
        consumer: manifest.downstream_identity(consumer)["binding_hash"]
        for consumer in MINUTE_CAPABILITY_REQUIRED_CONSUMERS
    }
    assert len(set(identities.values())) == len(identities)

    copied_manifest = tmp_path / MANIFEST_PATH.name
    copied_inventory = tmp_path / INVENTORY_PATH.name
    copied_manifest.write_bytes(MANIFEST_PATH.read_bytes())
    copied_inventory.write_bytes(INVENTORY_PATH.read_bytes() + b"\n")
    with pytest.raises(MinuteCapabilityManifestError, match="inventory 摘要"):
        load_minute_capability_manifest(
            copied_manifest,
            expected_manifest_hash=manifest.manifest_hash,
        )


def test_reference_package_rename_cannot_change_platform_identity() -> None:
    manifest = _manifest()
    package_root = ROOT / "research_packages/references"
    package_names = sorted(path.name for path in package_root.glob("minute_*"))
    assert [f"renamed-{name}" for name in package_names] != package_names
    assert _manifest().manifest_hash == manifest.manifest_hash


def test_catalog_session_and_rules_bind_the_same_platform_identity(tmp_path: Path) -> None:
    manifest = _manifest()
    declarative = load_default_declarative_catalog()
    compiled = compile_catalog(
        baseline=declarative.baseline,
        expected_baseline_hash=declarative.baseline.content_hash,
        manifest=declarative.manifest,
        contracts=declarative.contracts,
        decisions=declarative.decisions,
        release_root=tmp_path / "catalog-lock",
    )
    catalog_binding = compiled.policies["scope.minute.catalog.v4"]["rules"]
    session_binding = dict(load_session_policy_bundle().capability_binding)
    rule_binding = dict(load_minute_rule_snapshot_bundle().capability_binding)
    assert {
        catalog_binding["minute_capability_manifest_hash"],
        session_binding["minute_capability_manifest_hash"],
        rule_binding["minute_capability_manifest_hash"],
    } == {manifest.manifest_hash}


def test_manifest_rejects_noncanonical_order_time_and_dataset_pair() -> None:
    payload = _payload()
    payload["coverages"] = list(reversed(payload["coverages"]))
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="coverage_id"):
        MinuteCapabilityManifest.from_dict(payload)

    payload = _payload()
    payload["coverages"][0]["instrument"]["observation"]["start_at"] = (
        "2024-01-02 09:31:00+08:00"
    )
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="规范秒精度"):
        MinuteCapabilityManifest.from_dict(payload)

    payload = _payload()
    instrument = payload["coverages"][0]["instrument"]
    instrument["dataset_id"] = "cn_equity.minute_bar"
    instrument["observation"]["dataset_id"] = "cn_equity.minute_bar"
    _resign(payload)
    with pytest.raises(MinuteCapabilityManifestError, match="不匹配"):
        MinuteCapabilityManifest.from_dict(payload)


def test_halt_capability_declares_raw_day_and_unsupported_rules() -> None:
    manifest = _manifest()
    coverage = manifest.coverage_for_instrument("300784.XSHE")
    observation = coverage.instrument.observation
    assert coverage.instrument.source_adjustment_mode == "raw"
    assert coverage.instrument.source_usage == "pit_eligible"
    assert observation.observed_row_count == 240
    assert observation.start_at == "2024-06-07T09:31:00+08:00"
    assert observation.end_at == "2024-06-07T15:01:00+08:00"
    rules = load_minute_rule_snapshot_bundle()
    selected = [rule for rule in rules.rules if rule.instrument_id == "300784.XSHE"]
    assert {rule.rule_id for rule in selected} == set(coverage.required_rule_ids)
    assert all(rule.status == "unsupported" and rule.available_at is None for rule in selected)
    assert all(rule.effective_from.isoformat() == rule.effective_to.isoformat() == "2024-06-07" for rule in selected)
    assert all(rule.unsupported_reason == "explicit_historical_rule_bundle_required" for rule in selected)


def test_public_inventory_matches_original_observation_facts() -> None:
    original = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))
    public = json.loads(INVENTORY_PATH.with_name("minute_inventory.v3.public.json").read_text(encoding="utf-8"))
    assert public["source_inventory_hash"] == hashlib.sha256(INVENTORY_PATH.read_bytes()).hexdigest()
    private_fields = {"source", "source_stat", "source_facts", "database", "query"}
    original["observations"] = [
        {key: value for key, value in row.items() if key not in private_fields}
        for row in original["observations"]
    ]
    assert public["inventory"] == original
