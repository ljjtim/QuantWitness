from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from datetime import date
from pathlib import Path

import pytest

import yaml

from research_pipeline.catalog import CompiledCatalog, DriftAttestation, PolicyContract
from research_pipeline.data_plane import (
    ADMITTED_PLAN_VERSION,
    FilterOperator,
    FilterPredicate,
    QueryBudget,
    QueryCatalogUnapprovedError,
    QueryIR,
    QueryIRInvalidError,
    QueryPurpose,
    SortKey,
    DateRangeV1,
    UniverseSelection,
    admit_query,
)
from research_pipeline.data_plane.admitted_plan_codec import admitted_plan_from_dict
from research_pipeline.platform import typed_canonical_hash


def _inputs(field_order=None):
    catalog = load_synthetic_compiled_catalog()
    binding = catalog.bindings["cn_equity.daily_bar.local.v1"]
    policy = catalog.policies[binding["drift_policy_id"]]
    attestation = DriftAttestation(
        catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        PolicyContract(**dict(policy)).content_hash,
        True,
    )
    fields = field_order or (
        "fld_equity_daily_close",
        "fld_equity_daily_date",
        "fld_equity_daily_code",
    )
    query = QueryIR(
        "cn_equity.daily_bar",
        int(catalog.datasets["cn_equity.daily_bar"]["dataset_version"]),
        tuple(fields),
        QueryPurpose.FEATURE,
        DateRangeV1(date(2025, 1, 2), date(2025, 1, 10)),
        UniverseSelection(("000001.XSHE", "600000.XSHG")),
        (FilterPredicate("fld_equity_daily_close", FilterOperator.RANGE, (0.0, 1000.0)),),
        (SortKey("fld_equity_daily_date"), SortKey("fld_equity_daily_code")),
        QueryBudget(1000, 10_000_000, 128),
        adjustment="unadjusted",
    )
    return catalog, binding, attestation, query


def test_query_plan_is_frozen_and_field_order_has_stable_identity():
    catalog, binding, attestation, query = _inputs()
    first = admit_query(query, catalog=catalog, binding=binding, attestation=attestation)
    _, _, _, reordered = _inputs(tuple(reversed(query.field_ids)))
    second = admit_query(reordered, catalog=catalog, binding=binding, attestation=attestation)
    assert first.plan_hash == second.plan_hash
    assert first.query.field_ids == (
        "fld_equity_daily_date",
        "fld_equity_daily_code",
        "fld_equity_daily_close",
    )
    assert first.daily_availability_policy_ref == "available.daily.v1"
    assert first.daily_availability_rule == "next_session_open"
    assert first.plan_version == ADMITTED_PLAN_VERSION
    assert admitted_plan_from_dict(first.to_dict()).plan_hash == first.plan_hash
    with pytest.raises(FrozenInstanceError):
        first.query.field_ids = ()


def test_default_result_cardinality_does_not_change_existing_plan_identity():
    catalog, binding, attestation, query = _inputs()
    plan = admit_query(query, catalog=catalog, binding=binding, attestation=attestation)

    assert plan.result_cardinality == "one_or_more"
    assert "result_cardinality" not in plan.identity_payload()
    optional = replace(plan, result_cardinality="zero_or_more")
    assert optional.identity_payload()["result_cardinality"] == "zero_or_more"
    assert optional.plan_hash != plan.plan_hash


def test_relation_dataset_has_no_fake_instrument_axis():
    catalog, _, _, query = _inputs()
    payload = deepcopy(dict(catalog.payload))
    dataset = next(
        item
        for item in payload["datasets"]
        if item["dataset_id"] == query.dataset_id
    )
    dataset["entity_axis"] = "relation"
    unsigned = {key: value for key, value in payload.items() if key != "catalog_hash"}
    payload["catalog_hash"] = typed_canonical_hash(unsigned)
    relation_catalog = CompiledCatalog.from_payload(payload)
    binding = relation_catalog.bindings["cn_equity.daily_bar.local.v1"]
    policy = relation_catalog.policies[binding["drift_policy_id"]]
    attestation = DriftAttestation(
        relation_catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        PolicyContract(**dict(policy)).content_hash,
        True,
    )
    bounded_relation = replace(
        query,
        universe=UniverseSelection(snapshot_id="relation-snapshot-1"),
    )

    plan = admit_query(
        bounded_relation,
        catalog=relation_catalog,
        binding=binding,
        attestation=attestation,
    )

    assert plan.instrument_field is None
    assert admitted_plan_from_dict(plan.to_dict()) == plan
    with pytest.raises(QueryIRInvalidError, match="非证券关系"):
        admit_query(
            query,
            catalog=relation_catalog,
            binding=binding,
            attestation=attestation,
        )


def test_query_ir_rejects_unbounded_or_unstable_requests():
    _, _, _, query = _inputs()
    with pytest.raises(QueryIRInvalidError, match="稳定排序"):
        QueryIR(
            query.dataset_id,
            query.dataset_version,
            query.field_ids,
            query.purpose,
            query.time_range,
            query.universe,
            (),
            (),
            query.budget,
        )


def test_admission_rejects_physical_or_unknown_field():
    catalog, binding, attestation, query = _inputs()
    bad = QueryIR(
        query.dataset_id,
        query.dataset_version,
        ("close",),
        query.purpose,
        query.time_range,
        query.universe,
        (),
        query.sort,
        query.budget,
    )
    with pytest.raises(QueryIRInvalidError, match="不属于 dataset"):
        admit_query(bad, catalog=catalog, binding=binding, attestation=attestation)


def test_admission_rejects_sort_that_cannot_keep_primary_key_monotonic():
    catalog, binding, attestation, query = _inputs()
    bad = replace(
        query,
        sort=(
            SortKey("fld_equity_daily_close"),
            SortKey("fld_equity_daily_date"),
            SortKey("fld_equity_daily_code"),
        ),
    )

    with pytest.raises(QueryIRInvalidError, match="primary_key 的原顺序开头"):
        admit_query(bad, catalog=catalog, binding=binding, attestation=attestation)


def test_all_current_research_packages_use_catalog_primary_key_sort_prefix() -> None:
    """凡是能进入当前 Catalog 准入的请求，都不能留到运行时才因排序失败。"""

    catalog = load_synthetic_compiled_catalog()
    package_root = Path(__file__).resolve().parents[1] / "research_packages"
    checked: list[str] = []
    for spec_path in sorted(package_root.rglob("spec/research.yaml")):
        if "_TEMPLATE" in spec_path.parts:
            continue
        payload = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
        for request in payload.get("requests", []):
            dataset = catalog.datasets.get(request["dataset_id"])
            if dataset is None or request["dataset_version"] != dataset["dataset_version"]:
                continue
            declared_fields = set(request["field_ids"])
            declared_fields.update(item["field_id"] for item in request["filters"])
            declared_fields.update(item["field_id"] for item in request["sort"])
            if not declared_fields <= set(dataset["fields"]):
                continue
            primary_key = tuple(dataset["primary_key"])
            prefix = tuple(
                item["field_id"] for item in request["sort"][: len(primary_key)]
            )
            descending = tuple(
                bool(item.get("descending", False))
                for item in request["sort"][: len(primary_key)]
            )
            identity = f"{spec_path.parent.parent.name}:{request['request_id']}"
            assert prefix == primary_key, identity
            assert not any(descending), identity
            checked.append(identity)

    assert checked


def test_event_dataset_prefers_instrument_logical_identifier() -> None:
    catalog = load_synthetic_compiled_catalog()
    binding = catalog.bindings["cn_etf.corporate_action.local.v1"]
    policy = catalog.policies[binding["drift_policy_id"]]
    attestation = DriftAttestation(
        catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        PolicyContract(**dict(policy)).content_hash,
        True,
    )
    query = QueryIR(
        "cn_etf.corporate_action",
        2,
        (
            "fld_etf_ca_id",
            "fld_etf_ca_code",
            "fld_etf_ca_event_id",
            "fld_etf_ca_ex_date",
        ),
        QueryPurpose.AUDIT,
        DateRangeV1(date(2024, 1, 1), date(2024, 1, 31)),
        UniverseSelection(("510300",)),
        (),
        (SortKey("fld_etf_ca_id"),),
        QueryBudget(100, 1_000_000, 100),
        adjustment="none",
        as_of="2024-01-31",
    )

    plan = admit_query(
        query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )

    assert plan.instrument_field == "fld_etf_ca_code"
    assert plan.daily_availability_policy_ref is None
    assert plan.daily_availability_rule is None


def test_daily_policy_content_drift_is_rejected_by_admit() -> None:
    catalog, _, _, query = _inputs()
    payload = deepcopy(dict(catalog.payload))
    policy = next(
        item
        for item in payload["policies"]
        if item["policy_id"] == "available.daily.v1"
    )
    policy["rules"] = {"available_after": "completed_session_close"}
    unsigned = {key: value for key, value in payload.items() if key != "catalog_hash"}
    payload["catalog_hash"] = typed_canonical_hash(unsigned)
    drifted = CompiledCatalog.from_payload(payload)
    binding = drifted.bindings["cn_equity.daily_bar.local.v1"]
    drift_policy = PolicyContract(
        **dict(drifted.policies[binding["drift_policy_id"]])
    )
    attestation = DriftAttestation(
        drifted.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        drift_policy.content_hash,
        True,
    )

    with pytest.raises(
        QueryCatalogUnapprovedError,
        match="旧政策已退役",
    ):
        admit_query(
            query,
            catalog=drifted,
            binding=binding,
            attestation=attestation,
        )


def test_plan_codec_rejects_v1_and_unclosed_daily_availability() -> None:
    catalog, binding, attestation, query = _inputs()
    plan = admit_query(
        query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )

    retired = deepcopy(plan.to_dict())
    retired["plan_version"] = "admitted-query-plan-v2"
    with pytest.raises(QueryIRInvalidError, match="版本不受支持"):
        admitted_plan_from_dict(retired)

    prior_current = deepcopy(plan.to_dict())
    prior_current["plan_version"] = "admitted-query-plan-v4"
    with pytest.raises(QueryIRInvalidError, match="版本不受支持"):
        admitted_plan_from_dict(prior_current)

    missing_rule = deepcopy(plan.to_dict())
    missing_rule["daily_availability"] = {
        "policy_ref": "available.daily.v1",
    }
    with pytest.raises(QueryIRInvalidError, match="daily_availability schema 不匹配"):
        admitted_plan_from_dict(missing_rule)

    extra_field = deepcopy(plan.to_dict())
    extra_field["daily_availability"]["calendar"] = "natural_day"
    with pytest.raises(QueryIRInvalidError, match="daily_availability schema 不匹配"):
        admitted_plan_from_dict(extra_field)
