from __future__ import annotations

import pytest

from research_pipeline.catalog import CatalogFinancialSemanticsError, CatalogParseError, FieldFamilySource, expand_field_family


def _family(**overrides):
    values = dict(
        family_id="alpha_demo", family_version=1, dataset_id="factor.alpha.demo",
        candidate_revision="schema-1", column_regex=r"^alpha(?P<number>[0-9]{3})$",
        logical_name_template="factor.alpha_demo.alpha{number}", expected_count=2,
        defaults={
            "field_id_template": "fld_alpha_demo_{number}", "field_version": 1,
            "data_type": "float64", "semantic_type": "factor_score", "unit": "dimensionless",
            "nullable": True, "availability_policy": "factor.next_open.v1",
            "frequency_scope": ["daily"], "instrument_scope": ["equity"],
        },
    )
    values.update(overrides)
    return FieldFamilySource(**values)


def test_family_expands_deterministically_and_ignores_metadata_columns():
    result = expand_field_family(_family(), ("code", "alpha002", "date", "alpha001"))
    assert [item.field_id for item in result] == ["fld_alpha_demo_001", "fld_alpha_demo_002"]
    assert [item.logical_name for item in result] == ["factor.alpha_demo.alpha001", "factor.alpha_demo.alpha002"]


def test_family_expected_count_and_financial_template_fail_closed():
    with pytest.raises(CatalogParseError, match="期望 2 列"):
        expand_field_family(_family(), ("alpha001",))
    family = _family(defaults={**dict(_family().defaults), "semantic_type": "financial"})
    with pytest.raises(CatalogFinancialSemanticsError):
        expand_field_family(family, ("alpha001", "alpha002"))
