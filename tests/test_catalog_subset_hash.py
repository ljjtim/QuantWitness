from __future__ import annotations

from dataclasses import replace

import pytest

from research_pipeline.catalog import (
    ApprovalDecision,
    CatalogCoverageBaseline,
    CatalogReferenceError,
    CatalogSourceManifest,
    CompiledCatalog,
    DatasetContract,
    FieldContract,
    PhysicalBindingContract,
    PolicyContract,
    TransformContract,
    compile_catalog,
    describe_transform,
)


def _copy_value(value):
    return value


TRANSFORM = describe_transform(_copy_value, transform_id="fixture.copy.v1", implementation_version=1,
                               inputs=("a.value",), outputs=("a.derived",))


def _contracts(*, with_third=False):
    yield PolicyContract("drift.strict.v1", 1, "schema_drift", {"schema_changed": "reject"})
    yield PolicyContract("revision.none.v1", 1, "revision", {"mode": "none"})
    for name in ("a", "b", "c") if with_third else ("a", "b"):
        dataset_id = f"ds.{name}"
        availability = f"available.{name}.v1"
        day, value = f"{name}.day", f"{name}.value"
        fields = (day, value, "a.derived") if name == "a" else (day, value)
        yield PolicyContract(availability, 1, "availability", {"after": "next_open"})
        yield FieldContract(day, f"fixture.{day}", 1, "date32", "date", "day", False,
                            availability, ("daily",), ("equity",))
        for field_id in fields[1:]:
            yield FieldContract(field_id, f"fixture.{field_id}", 1, "float64", "value", "dimensionless",
                                False, availability, ("daily",), ("equity",))
        yield DatasetContract(dataset_id, 1, "cn_stock", "equity", "daily", (day,), fields,
                              day, availability, "drift.strict.v1", (day,))
        columns = {day: {"kind": "direct", "column": "date"}, value: {"kind": "direct", "column": "value"}}
        if name == "a":
            columns["a.derived"] = {"kind": "transform", "transform_id": TRANSFORM.transform_id}
        for profile, environment in (("source", "prod"), ("source", "test"), ("shadow", "prod")):
            yield PhysicalBindingContract(f"{name}.{profile}.{environment}", 1, dataset_id, 1,
                                          profile, environment, f"prices_{name}", "fixture-schema",
                                          "drift.strict.v1", columns)
    yield TransformContract(TRANSFORM.transform_id, 1, TRANSFORM.transform_id, TRANSFORM.code_hash,
                            TRANSFORM.inputs, TRANSFORM.outputs, {}, {"kind": "feature"}, True)


def _compile(release, contracts):
    keys = {DatasetContract: ("dataset", "dataset_id"), FieldContract: ("field", "field_id"),
            PhysicalBindingContract: ("physical_binding", "binding_id"), PolicyContract: ("policy", "policy_id"),
            TransformContract: ("transform", "transform_id")}
    datasets = tuple(item.dataset_id for item in contracts if isinstance(item, DatasetContract))
    baseline = CatalogCoverageBaseline("fixture", 1, ("daily",))
    manifest = CatalogSourceManifest("fixture", 1, baseline.content_hash, None,
                                     ("daily",), (), {}, {"daily": datasets})
    now = "2026-07-13T00:00:00Z"
    decisions = [ApprovalDecision("coverage_slot", "daily", None, "approved", "fixture", (), "test", now)]
    for item in contracts:
        kind, key = keys[type(item)]
        decisions.append(ApprovalDecision(kind, getattr(item, key), item.content_hash,
                                          "approved", "fixture", (), "test", now))
    return compile_catalog(baseline=baseline, expected_baseline_hash=baseline.content_hash, manifest=manifest,
                           contracts=contracts, decisions=decisions, release_root=release,
                           transform_descriptors=(TRANSFORM,))


@pytest.fixture
def baseline(tmp_path):
    contracts = tuple(_contracts())
    return _compile(tmp_path / "baseline", contracts), contracts


def test_subset_hash_ignores_id_order_and_duplicates_and_does_not_write_lock(tmp_path, baseline):
    catalog, _ = baseline
    release = tmp_path / "baseline"
    lock = release / catalog.payload["compile_id"] / "catalog.lock.json"
    original = lock.read_bytes()
    loaded = CompiledCatalog.load(release)
    expected = loaded.subset_hash(["ds.a", "ds.b"])
    assert expected == catalog.subset_hash(iter(["ds.b", "ds.a", "ds.a"]))
    assert expected != loaded.subset_hash(["ds.a"])
    assert loaded.catalog_hash == catalog.catalog_hash
    assert lock.read_bytes() == original


def test_subset_hash_isolates_unrelated_dataset_with_own_fields_binding_and_policy(tmp_path, baseline):
    catalog, _ = baseline
    changed = _compile(tmp_path / "changed", tuple(_contracts(with_third=True)))
    assert changed.catalog_hash != catalog.catalog_hash
    assert changed.subset_hash(["ds.a", "ds.b"]) == catalog.subset_hash(["ds.a", "ds.b"])


@pytest.mark.parametrize(("key", "target", "updates"), [
    ("binding_id", "a.source.prod", {"object_name": "changed_prices"}),
    ("field_id", "a.value", {"data_type": "float32"}),
    ("policy_id", "available.a.v1", {"rules": {"after": "completed_day"}}),
    ("transform_id", TRANSFORM.transform_id, {"time_policy": {"kind": "feature", "after": "next_open"}}),
])
def test_subset_hash_covers_selected_contracts(tmp_path, baseline, key, target, updates):
    catalog, contracts = baseline
    changed = _compile(tmp_path / "changed", tuple(
        replace(item, **updates) if getattr(item, key, None) == target else item for item in contracts
    ))
    assert changed.subset_hash(["ds.a", "ds.b"]) != catalog.subset_hash(["ds.a", "ds.b"])


def test_subset_hash_filters_profile_and_environment_independently(tmp_path, baseline):
    catalog, contracts = baseline
    changed = _compile(tmp_path / "changed", tuple(
        replace(item, object_name="different_shadow_prices")
        if getattr(item, "binding_id", None) == "a.shadow.prod" else item for item in contracts
    ))
    for filters in ({"source_profile": "source"}, {"environment": "test"},
                    {"source_profile": "source", "environment": "prod"}):
        assert changed.subset_hash(["ds.a"], **filters) == catalog.subset_hash(["ds.a"], **filters)
    for filters in ({}, {"source_profile": "shadow"}, {"environment": "prod"},
                    {"source_profile": "shadow", "environment": "prod"}):
        assert changed.subset_hash(["ds.a"], **filters) != catalog.subset_hash(["ds.a"], **filters)


@pytest.mark.parametrize(("ids", "message"), [([], "至少指定一个"), (["ds.a", "ds.unknown"], "ds.unknown")])
def test_subset_hash_rejects_empty_or_unknown_ids(baseline, ids, message):
    catalog, _ = baseline
    with pytest.raises(CatalogReferenceError, match=message):
        catalog.subset_hash(ids)
