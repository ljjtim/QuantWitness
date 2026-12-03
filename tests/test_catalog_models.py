from __future__ import annotations

from dataclasses import replace

import pytest

from research_pipeline.catalog import (
    CatalogReferenceError,
    ApprovalDecision,
    CatalogFinancialSemanticsError,
    CatalogParseError,
    DatasetContract,
    FieldContract,
    PhysicalBindingContract,
    PolicyContract,
    validate_contract_set,
)


def _policies():
    return (
        PolicyContract("available.daily.v1", 1, "availability", {"available_after": "next_open"}),
        PolicyContract("drift.strict.v1", 1, "schema_drift", {"unknown": "reject"}),
        PolicyContract("revision.none.v1", 1, "revision", {"mode": "none"}),
    )


def test_catalog_contracts_are_immutable_and_hash_stable():
    field = FieldContract(
        "fld_open_001", "market.bar.open", 1, "float64", "price", "CNY", False,
        "available.daily.v1", ("daily",), ("equity",), ("unadjusted",), ("open",),
    )
    assert field.content_hash == replace(field).content_hash
    assert field.content_hash != replace(field, nullable=True).content_hash
    with pytest.raises(TypeError):
        field.finance_semantics["x"] = 1


def test_financial_field_requires_full_point_in_time_semantics():
    with pytest.raises(CatalogFinancialSemanticsError, match="财务字段缺少语义"):
        FieldContract(
            "fld_fin_001", "finance.income.revenue", 1, "float64", "financial", "CNY", True,
            "financial.pub_date.v1", ("quarterly",), ("equity",), finance_semantics={"report_period": "quarter"},
            observation_model="point_in_time",
            observation_keys={
                "available_time_field": "fld_fin_pub_date",
                "revision_field": "fld_fin_revision",
            },
        )


def test_observation_model_replaces_logical_name_guessing():
    static_finance = FieldContract(
        "fld_fin_static",
        "finance.reference.currency",
        1,
        "string",
        "reference",
        "dimensionless",
        False,
        "available.reference.v1",
        ("static",),
        ("equity",),
    )
    assert static_finance.observation_model == "static_reference"

    with pytest.raises(CatalogFinancialSemanticsError, match="财务字段缺少语义"):
        FieldContract(
            "fld_event_value",
            "announcement.forecast.profit_min",
            1,
            "float64",
            "financial",
            "CNY",
            True,
            "available.announcement.v1",
            ("event",),
            ("equity",),
            observation_model="point_in_time",
            observation_keys={
                "available_time_field": "fld_event_pub_date",
                "revision_field": "fld_event_revision",
            },
        )


def test_legacy_contract_cannot_hide_v2_semantics_from_hash() -> None:
    with pytest.raises(CatalogParseError, match="v1 FieldContract"):
        FieldContract(
            "fld_legacy_event",
            "announcement.legacy.event",
            1,
            "date32",
            "date",
            "day",
            False,
            "available.legacy.v1",
            ("event",),
            ("equity",),
            observation_model="market_event",
            observation_keys={
                "event_time_field": "fld_legacy_event",
                "available_time_field": "fld_legacy_event",
            },
            contract_version="catalog-contract-v1",
        )
    with pytest.raises(CatalogParseError, match="v1 PolicyContract"):
        PolicyContract(
            "scope.legacy.v1",
            1,
            "reference_scope",
            {"scope": "legacy"},
            contract_version="catalog-contract-v1",
            validator_id="catalog.minute.reference-scope.v1",
            applicability={"market": "cn", "frequency": "minute"},
        )


def test_contract_set_rejects_alias_and_reference_conflicts():
    first = FieldContract(
        "fld_a", "market.a", 1, "float64", "price", "CNY", False,
        "available.daily.v1", ("daily",), ("equity",), aliases=("dup",),
    )
    second = FieldContract(
        "fld_b", "market.b", 1, "float64", "price", "CNY", False,
        "available.daily.v1", ("daily",), ("equity",), aliases=("dup",),
    )
    with pytest.raises(CatalogReferenceError, match="别名重复"):
        validate_contract_set((*_policies(), first, second))


def test_dataset_binding_reference_closure():
    date = FieldContract("fld_date", "market.date", 1, "date32", "date", "day", False, "available.daily.v1", ("daily",), ("equity",))
    code = FieldContract("fld_code", "instrument.id", 1, "string", "identifier", "dimensionless", False, "available.daily.v1", ("daily",), ("equity",))
    dataset = DatasetContract("cn_equity.daily", 1, "cn_stock", "equity", "daily", ("fld_date", "fld_code"), ("fld_date", "fld_code"), "fld_date", "available.daily.v1", "drift.strict.v1", ("fld_date", "fld_code"))
    binding = PhysicalBindingContract("local.daily.v1", 1, dataset.dataset_id, 1, "source", "prod", "daily_price", "sha256:schema", "drift.strict.v1", {"fld_date": {"kind": "direct", "column": "date"}, "fld_code": {"kind": "direct", "column": "code"}})
    assert validate_contract_set((*_policies(), date, code, dataset, binding))


def test_dataset_result_cardinality_default_keeps_existing_payload_identity():
    positional = DatasetContract(
        "cn_equity.daily", 1, "cn_stock", "equity", "daily",
        ("fld_date", "fld_code"), ("fld_date", "fld_code"), "fld_date",
        "available.daily.v1", "drift.strict.v1", ("fld_date", "fld_code"),
    )
    explicit_default = DatasetContract(
        "cn_equity.daily", 1, "cn_stock", "equity", "daily",
        ("fld_date", "fld_code"), ("fld_date", "fld_code"), "fld_date",
        "available.daily.v1", "drift.strict.v1", ("fld_date", "fld_code"),
        result_cardinality="one_or_more",
    )
    zero_or_more = DatasetContract(
        "cn_corporate_action.events", 1, "cn_stock", "equity", "event",
        ("fld_date", "fld_code"), ("fld_date", "fld_code"), "fld_date",
        "available.pit.v1", "drift.strict.v1", ("fld_date", "fld_code"),
        result_cardinality="zero_or_more",
    )

    assert positional.to_dict() == explicit_default.to_dict()
    assert positional.content_hash == explicit_default.content_hash
    assert "result_cardinality" not in positional.to_dict()
    assert zero_or_more.to_dict()["result_cardinality"] == "zero_or_more"
    with pytest.raises(CatalogParseError, match="result_cardinality"):
        DatasetContract(
            "bad", 1, "cn_stock", "equity", "event",
            ("fld_date", "fld_code"), ("fld_date", "fld_code"), "fld_date",
            "available.pit.v1", "drift.strict.v1", ("fld_date", "fld_code"),
            result_cardinality="optional",
        )


def test_approval_requires_utc_and_stable_decision():
    with pytest.raises(CatalogParseError, match="UTC"):
        ApprovalDecision("field", "fld_a", "hash", "approved", "ok", (), "reviewer", "2026-07-13T10:00:00+08:00")
    item = ApprovalDecision("field", "fld_a", "hash", "approved", "ok", (), "reviewer", "2026-07-13T02:00:00Z")
    assert item.to_dict()["decision"] == "approved"
