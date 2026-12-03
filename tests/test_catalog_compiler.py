from __future__ import annotations

from dataclasses import replace
import json

import duckdb
import pytest

from research_pipeline.catalog import (
    CatalogDriftError,
    ApprovalDecision, CatalogCoverageBaseline, CatalogPreflight, CatalogReferenceError,
    CatalogSourceManifest, CompiledCatalog, DatasetContract, DuckDBSourceInspector,
    FieldContract, PhysicalBindingContract, PolicyContract, TransformContract,
    compile_catalog, validate_contract_set,
)


NOW = "2026-07-13T00:00:00Z"


def _approval(kind, identifier, payload_hash, decision="approved"):
    return ApprovalDecision(kind, identifier, payload_hash, decision, "fixture", (), "test", NOW)


def _fixture(tmp_path):
    db = tmp_path / "source.duckdb"
    with duckdb.connect(str(db)) as connection:
        connection.execute("CREATE TABLE prices(date DATE, code VARCHAR)")
    inspector = DuckDBSourceInspector(db, source_profile="source", environment="test")
    inventory = inspector.observe_current_schema("prices")
    policies = (
        PolicyContract("available.daily.v1", 1, "availability", {"after": "next_open"}),
        PolicyContract("drift.strict.v1", 1, "schema_drift", {"schema_changed": "reject"}),
        PolicyContract("revision.none.v1", 1, "revision", {"mode": "none"}),
    )
    fields = (
        FieldContract("fld_date", "market.date", 1, "date32", "date", "day", False, "available.daily.v1", ("daily",), ("equity",)),
        FieldContract("fld_code", "instrument.id", 1, "string", "identifier", "dimensionless", False, "available.daily.v1", ("daily",), ("equity",)),
    )
    dataset = DatasetContract("prices", 1, "cn_stock", "equity", "daily", ("fld_date", "fld_code"), ("fld_date", "fld_code"), "fld_date", "available.daily.v1", "drift.strict.v1", ("fld_date", "fld_code"))
    binding = PhysicalBindingContract("prices.v1", 1, "prices", 1, "source", "test", "prices", inventory.schema_revision, "drift.strict.v1", {"fld_date": {"kind": "direct", "column": "date"}, "fld_code": {"kind": "direct", "column": "code"}})
    contracts = (*policies, *fields, dataset, binding)
    decisions = tuple(_approval({FieldContract: "field", DatasetContract: "dataset", PolicyContract: "policy", PhysicalBindingContract: "physical_binding"}[type(item)], getattr(item, {FieldContract: "field_id", DatasetContract: "dataset_id", PolicyContract: "policy_id", PhysicalBindingContract: "binding_id"}[type(item)]), item.content_hash) for item in contracts)
    baseline = CatalogCoverageBaseline("baseline.v1", 1, ("daily_prices",))
    decisions += (_approval("coverage_slot", "daily_prices", None),)
    manifest = CatalogSourceManifest(
        "catalog.v1", 1, baseline.content_hash, None,
        ("daily_prices",), (), {}, {"daily_prices": ("prices",)},
    )
    return db, inspector, baseline, manifest, contracts, decisions


def test_compile_is_deterministic_loadable_and_preflight_is_current(tmp_path):
    db, inspector, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    root = tmp_path / "releases"
    first = compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=manifest, contracts=contracts, decisions=decisions, release_root=root)
    second = compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=manifest, contracts=contracts, decisions=decisions, release_root=root)
    assert first.catalog_hash == second.catalog_hash == CompiledCatalog.load(root).catalog_hash
    binding, attestation = CatalogPreflight(first).resolve_current_binding(inspector=inspector, dataset_id="prices", dataset_version=1, source_profile="source", environment="test", binding_version=1)
    assert binding["binding_id"] == "prices.v1" and attestation.passed
    with duckdb.connect(str(db)) as connection:
        connection.execute("ALTER TABLE prices ADD COLUMN volume BIGINT")
    with pytest.raises(CatalogDriftError, match="schema drift"):
        CatalogPreflight(first).resolve_current_binding(inspector=inspector, dataset_id="prices", dataset_version=1, source_profile="source", environment="test", binding_version=1)


def test_binding_payload_change_accepts_increased_binding_version(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    root = tmp_path / "releases"
    compile_catalog(
        baseline=baseline,
        expected_baseline_hash=baseline.content_hash,
        manifest=manifest,
        contracts=contracts,
        decisions=decisions,
        release_root=root,
    )
    compile_id = (root / "CURRENT").read_text(encoding="utf-8")
    previous_manifest = json.loads(
        (root / compile_id / "catalog.source-manifest.json").read_text(
            encoding="utf-8"
        )
    )
    original = next(
        item for item in contracts if isinstance(item, PhysicalBindingContract)
    )
    updated = PhysicalBindingContract(
        original.binding_id,
        2,
        original.dataset_id,
        original.dataset_version,
        original.source_profile,
        original.environment,
        original.object_name,
        "f" * 64,
        original.drift_policy_id,
        original.column_bindings,
    )
    next_contracts = tuple(
        updated if item is original else item for item in contracts
    )
    next_decisions = tuple(
        item
        for item in decisions
        if not (
            item.target_kind == "physical_binding"
            and item.target_id == original.binding_id
        )
    ) + (_approval("physical_binding", updated.binding_id, updated.content_hash),)
    next_manifest = CatalogSourceManifest(
        manifest.manifest_id,
        2,
        baseline.content_hash,
        previous_manifest["manifest_core_hash"],
        manifest.active_slots,
        manifest.retired_slots,
        manifest.sources,
        manifest.slot_targets,
    )

    compiled = compile_catalog(
        baseline=baseline,
        expected_baseline_hash=baseline.content_hash,
        manifest=next_manifest,
        contracts=next_contracts,
        decisions=next_decisions,
        release_root=root,
    )

    assert compiled.bindings[updated.binding_id]["binding_version"] == 2


def test_compile_rejects_missing_approval_and_slot_disappearance(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    root = tmp_path / "releases"
    with pytest.raises(CatalogReferenceError, match="payload 决定"):
        compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=manifest, contracts=contracts, decisions=decisions[:-2], release_root=root)
    compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=manifest, contracts=contracts, decisions=decisions, release_root=root)
    current = (root / "CURRENT").read_text(encoding="utf-8")
    previous = json.loads((root / current / "catalog.source-manifest.json").read_text(encoding="utf-8"))
    reduced = CatalogSourceManifest(
        "catalog.v1", 2, baseline.content_hash, previous["manifest_core_hash"],
        ("other",), (), {}, {"other": ("prices",)},
    )
    reduced_decisions = decisions + (_approval("coverage_slot", "other", None),)
    with pytest.raises(CatalogReferenceError, match="无痕消失"):
        compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=reduced, contracts=contracts, decisions=reduced_decisions, release_root=root)


def test_blocked_binding_cannot_be_approved_into_runtime_lock(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    binding = next(
        item for item in contracts if isinstance(item, PhysicalBindingContract)
    )
    blocked_binding = replace(binding, status="blocked")
    blocked_contracts = tuple(
        blocked_binding if item is binding else item for item in contracts
    )
    approved_decisions = tuple(
        _approval("physical_binding", blocked_binding.binding_id, blocked_binding.content_hash)
        if item.target_kind == "physical_binding"
        and item.target_id == binding.binding_id
        else item
        for item in decisions
    )

    with pytest.raises(CatalogReferenceError, match="blocked 合同不能通过 Approval"):
        compile_catalog(
            baseline=baseline,
            expected_baseline_hash=baseline.content_hash,
            manifest=manifest,
            contracts=blocked_contracts,
            decisions=approved_decisions,
            release_root=tmp_path / "releases",
        )


def test_non_finance_prefix_point_in_time_contract_is_enforced() -> None:
    observation_keys = {
        "available_time_field": "fld_announcement_pub",
        "revision_field": "fld_announcement_revision",
    }
    fields = tuple(
        FieldContract(
            field_id,
            logical_name,
            1,
            data_type,
            semantic_type,
            unit,
            False,
            "available.announcement.v1",
            ("event",),
            ("equity",),
            observation_model="point_in_time",
            observation_keys=observation_keys,
        )
        for field_id, logical_name, data_type, semantic_type, unit in (
            ("fld_announcement_pub", "announcement.publication_date", "date32", "date", "day"),
            ("fld_announcement_revision", "announcement.revised_at", "timestamp", "datetime", "microsecond"),
            ("fld_announcement_value", "announcement.value", "float64", "estimate", "dimensionless"),
        )
    )
    dataset = DatasetContract(
        "announcement.events",
        1,
        "cn_stock",
        "equity",
        "event",
        ("fld_announcement_pub", "fld_announcement_revision"),
        tuple(item.field_id for item in fields),
        "fld_announcement_pub",
        "available.announcement.v1",
        "drift.strict.v1",
        ("fld_announcement_pub", "fld_announcement_revision"),
        "revision.announcement.v1",
    )
    policies = (
        PolicyContract(
            "available.announcement.v1",
            1,
            "availability",
            {"available_time_field": "wrong_field"},
        ),
        PolicyContract(
            "revision.announcement.v1",
            1,
            "revision",
            {
                "revision_field": "fld_announcement_revision",
                "future_revision": "reject",
            },
        ),
        PolicyContract("drift.strict.v1", 1, "schema_drift", {"unknown": "reject"}),
    )
    binding = PhysicalBindingContract(
        "announcement.events.local.v1",
        1,
        dataset.dataset_id,
        1,
        "source",
        "prod",
        "events",
        "schema",
        "drift.strict.v1",
        {
            item.field_id: {"kind": "direct", "column": item.field_id}
            for item in fields
        },
    )

    with pytest.raises(CatalogReferenceError, match="可见时间字段"):
        validate_contract_set((*policies, *fields, dataset, binding))


def test_availability_source_added_field_must_belong_to_same_dataset() -> None:
    observation_keys = {
        "available_time_field": "fld_event_pub",
        "revision_field": "fld_event_mod",
    }
    fields = tuple(
        FieldContract(
            field_id,
            logical_name,
            1,
            data_type,
            semantic_type,
            unit,
            False,
            "available.event.v1",
            ("event",),
            ("equity",),
            observation_model="point_in_time",
            observation_keys=observation_keys,
        )
        for field_id, logical_name, data_type, semantic_type, unit in (
            ("fld_event_pub", "event.publication_date", "date32", "date", "day"),
            ("fld_event_mod", "event.revised_at", "timestamp", "datetime", "microsecond"),
            ("fld_event_value", "event.value", "float64", "estimate", "dimensionless"),
        )
    )
    dataset = DatasetContract(
        "event.rows", 1, "cn_stock", "equity", "event",
        ("fld_event_pub", "fld_event_mod"),
        tuple(item.field_id for item in fields),
        "fld_event_pub", "available.event.v1", "drift.strict.v1",
        ("fld_event_pub", "fld_event_mod"), "revision.event.v1",
    )
    policies = (
        PolicyContract(
            "available.event.v1", 1, "availability",
            {
                "available_time_field": "fld_event_pub",
                "source_added_time_field": "fld_other_dataset_add_time",
            },
        ),
        PolicyContract(
            "revision.event.v1", 1, "revision",
            {"revision_field": "fld_event_mod", "future_revision": "reject"},
        ),
        PolicyContract("drift.strict.v1", 1, "schema_drift", {"unknown": "reject"}),
    )

    with pytest.raises(CatalogReferenceError, match="源加入时间字段不存在"):
        validate_contract_set((*policies, *fields, dataset))


def test_lock_tamper_is_rejected(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    catalog = compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=manifest, contracts=contracts, decisions=decisions, release_root=tmp_path / "releases")
    payload = dict(catalog.payload)
    payload["compiler_version"] = "tampered"
    with pytest.raises(CatalogReferenceError, match="version|hash"):
        CompiledCatalog.from_payload(payload)


def test_compile_rejects_approved_coverage_without_dataset(tmp_path):
    baseline = CatalogCoverageBaseline("empty.v1", 1, ("empty",))
    manifest = CatalogSourceManifest(
        "empty.v1", 1, baseline.content_hash, None,
        ("empty",), (), {}, {"empty": ("missing.dataset",)},
    )
    decisions = (_approval("coverage_slot", "empty", None),)

    with pytest.raises(CatalogReferenceError, match="缺少运行 dataset"):
        compile_catalog(
            baseline=baseline,
            expected_baseline_hash=baseline.content_hash,
            manifest=manifest,
            contracts=(),
            decisions=decisions,
            release_root=tmp_path / "releases",
        )


def test_compile_rejects_duplicate_permanent_id(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    duplicate_field = next(item for item in contracts if isinstance(item, FieldContract))

    with pytest.raises(CatalogReferenceError, match="永久 ID 重复"):
        compile_catalog(
            baseline=baseline,
            expected_baseline_hash=baseline.content_hash,
            manifest=manifest,
            contracts=(*contracts, duplicate_field),
            decisions=decisions,
            release_root=tmp_path / "releases",
        )


def test_runtime_load_rejects_unpaired_audit(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    root = tmp_path / "releases"
    compile_catalog(
        baseline=baseline,
        expected_baseline_hash=baseline.content_hash,
        manifest=manifest,
        contracts=contracts,
        decisions=decisions,
        release_root=root,
    )
    compile_id = (root / "CURRENT").read_text(encoding="utf-8")
    audit_path = root / compile_id / "catalog.audit.json"
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    audit["decisions"][0]["reason"] = "伪造审批理由"
    audit_path.write_text(json.dumps(audit), encoding="utf-8")

    with pytest.raises(CatalogReferenceError, match="audit hash"):
        CompiledCatalog.load(root)


def test_compiled_catalog_rejects_duplicate_binding_resolution_key(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    original = next(
        item for item in contracts if isinstance(item, PhysicalBindingContract)
    )
    duplicate = PhysicalBindingContract(
        "prices.alternate.v1",
        original.binding_version,
        original.dataset_id,
        original.dataset_version,
        original.source_profile,
        original.environment,
        original.object_name,
        original.expected_schema_revision,
        original.drift_policy_id,
        original.column_bindings,
    )

    with pytest.raises(CatalogReferenceError, match="复合解析键重复"):
        compile_catalog(
            baseline=baseline,
            expected_baseline_hash=baseline.content_hash,
            manifest=manifest,
            contracts=(*contracts, duplicate),
            decisions=(*decisions, _approval("physical_binding", duplicate.binding_id, duplicate.content_hash)),
            release_root=tmp_path / "releases",
        )


def test_removed_permanent_id_cannot_be_reactivated(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    root = tmp_path / "releases"
    extra = PolicyContract("retired.policy.v1", 1, "revision", {"mode": "fixture"})
    first_contracts = (*contracts, extra)
    first_decisions = (*decisions, _approval("policy", extra.policy_id, extra.content_hash))
    compile_catalog(
        baseline=baseline,
        expected_baseline_hash=baseline.content_hash,
        manifest=manifest,
        contracts=first_contracts,
        decisions=first_decisions,
        release_root=root,
    )

    first_id = (root / "CURRENT").read_text(encoding="utf-8")
    first_manifest = json.loads(
        (root / first_id / "catalog.source-manifest.json").read_text(encoding="utf-8")
    )
    removed = PolicyContract(
        extra.policy_id,
        2,
        "revision",
        {"mode": "fixture"},
        status="removed",
    )
    second_manifest = CatalogSourceManifest(
        "catalog.v1", 2, baseline.content_hash,
        first_manifest["manifest_core_hash"], ("daily_prices",), (), {},
        {"daily_prices": ("prices",)},
    )
    second_decisions = tuple(
        item for item in first_decisions if item.target_id != extra.policy_id
    ) + (_approval("policy", removed.policy_id, removed.content_hash),)
    second_contracts = tuple(
        item for item in first_contracts if item is not extra
    ) + (removed,)
    compile_catalog(
        baseline=baseline,
        expected_baseline_hash=baseline.content_hash,
        manifest=second_manifest,
        contracts=second_contracts,
        decisions=second_decisions,
        release_root=root,
    )

    second_id = (root / "CURRENT").read_text(encoding="utf-8")
    second_manifest_payload = json.loads(
        (root / second_id / "catalog.source-manifest.json").read_text(encoding="utf-8")
    )
    reactivated = PolicyContract(
        extra.policy_id,
        3,
        "revision",
        {"mode": "reactivated"},
    )
    third_manifest = CatalogSourceManifest(
        "catalog.v1", 3, baseline.content_hash,
        second_manifest_payload["manifest_core_hash"], ("daily_prices",), (), {},
        {"daily_prices": ("prices",)},
    )
    third_decisions = tuple(
        item for item in second_decisions if item.target_id != removed.policy_id
    ) + (_approval("policy", reactivated.policy_id, reactivated.content_hash),)
    third_contracts = tuple(
        item for item in second_contracts if item is not removed
    ) + (reactivated,)

    with pytest.raises(CatalogReferenceError, match="不得复用"):
        compile_catalog(
            baseline=baseline,
            expected_baseline_hash=baseline.content_hash,
            manifest=third_manifest,
            contracts=third_contracts,
            decisions=third_decisions,
            release_root=root,
        )


def test_blocked_transform_does_not_require_registered_implementation(tmp_path):
    _, _, baseline, manifest, contracts, decisions = _fixture(tmp_path)
    blocked = TransformContract(
        "blocked.transform.v1",
        1,
        "missing.implementation.v1",
        "missing-code-hash",
        ("fld_date",),
        ("fld_code",),
        {},
        {"kind": "feature"},
        True,
    )
    root = tmp_path / "releases"
    compiled = compile_catalog(
        baseline=baseline,
        expected_baseline_hash=baseline.content_hash,
        manifest=manifest,
        contracts=(*contracts, blocked),
        decisions=(
            *decisions,
            _approval("transform", blocked.transform_id, blocked.content_hash, "blocked"),
        ),
        release_root=root,
    )

    assert blocked.transform_id not in compiled.transforms
    compile_id = (root / "CURRENT").read_text(encoding="utf-8")
    audit = json.loads((root / compile_id / "catalog.audit.json").read_text(encoding="utf-8"))
    assert any(
        item["target_id"] == blocked.transform_id
        for item in audit["blocked_entries"]
    )
