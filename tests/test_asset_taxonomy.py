from __future__ import annotations

import ast
from pathlib import Path

import pytest

from research_pipeline.catalog import CatalogParseError, DatasetContract
from research_pipeline.catalog.minute import MinuteDatasetSemantics
from research_pipeline.packages.models import LocalizationDecision, ResearchPackageError
from research_pipeline.platform.asset_taxonomy import (
    ASSET_CAPABILITY_MATRIX,
    CANONICAL_ASSET_CLASSES,
    AssetTaxonomyError,
    normalize_asset_class,
    require_canonical_asset_class,
    require_frequency,
    require_price_fields,
    require_simulation_entry,
)


def test_four_canonical_assets_have_complete_minimum_capabilities() -> None:
    assert tuple(ASSET_CAPABILITY_MATRIX) == CANONICAL_ASSET_CLASSES
    for asset_class, capability in ASSET_CAPABILITY_MATRIX.items():
        assert capability.asset_class == asset_class
        assert capability.instrument_types
        assert capability.frequencies
        assert capability.price_fields
        assert capability.trading_calendar in CANONICAL_ASSET_CLASSES


@pytest.mark.parametrize(
    ("alias", "canonical"),
    (("cn_fund", "cn_etf"), ("cn_futures", "cn_future")),
)
def test_historical_aliases_normalize_only_at_declaration_entries(
    alias: str,
    canonical: str,
) -> None:
    assert normalize_asset_class(alias) == canonical
    with pytest.raises(AssetTaxonomyError, match="仅允许出现在声明入口"):
        require_canonical_asset_class(alias)


@pytest.mark.parametrize("value", ("cn_futuer", "CN_ETF", " cn_etf", ""))
def test_unknown_or_ambiguous_assets_fail_closed_with_support_list(value: str) -> None:
    with pytest.raises(AssetTaxonomyError) as caught:
        normalize_asset_class(value)
    assert all(asset in str(caught.value) for asset in CANONICAL_ASSET_CLASSES)


def test_package_and_catalog_serialize_aliases_as_canonical_values() -> None:
    decision = LocalizationDecision(
        "loc-etf",
        "原研究使用基金分类",
        "cn_fund",
        "映射到交易所交易基金",
        ("source-etf",),
        "adopted",
        "none",
    )
    assert decision.to_dict()["local_market"] == "cn_etf"

    dataset = DatasetContract(
        "cn_fund.minute_bar",
        1,
        "cn_fund",
        "etf",
        "minute",
        ("dt", "code"),
        ("dt", "code"),
        "dt",
        "available.minute.completed_bar.v1",
        "drift.strict.v1",
        ("dt", "code"),
    )
    assert dataset.to_dict()["market"] == "cn_etf"

    with pytest.raises(CatalogParseError, match="instrument_type"):
        DatasetContract(
            "bad.dataset",
            1,
            "cn_fund",
            "future_contract",
            "minute",
            ("dt", "code"),
            ("dt", "code"),
            "dt",
            "available.minute.completed_bar.v1",
            "drift.strict.v1",
            ("dt", "code"),
        )


def test_etf_alias_reaches_lean_through_canonical_contract() -> None:
    semantics = MinuteDatasetSemantics(
        "cn_fund",
        "tradable",
        "1m",
        "Asia/Shanghai",
        "naive_local_wall_clock",
        "completed_bar_end",
        "session.cn_fund.minute.v1",
        "available.minute.completed_bar.v1",
        "scope.minute.catalog.v2",
        "historical_batch",
        ("quality.minute.common_fields.v1",),
    )
    assert semantics.asset_class == "cn_etf"
    require_simulation_entry(semantics.asset_class, "lean_minute")


def test_capability_mismatches_fail_closed() -> None:
    with pytest.raises(AssetTaxonomyError, match="frequency"):
        require_frequency("cn_stock", "tick")
    with pytest.raises(AssetTaxonomyError, match="price_fields"):
        require_price_fields("cn_stock", ("settlement",))
    with pytest.raises(AssetTaxonomyError, match="simulation_entry"):
        require_simulation_entry("cn_index", "lean_minute")
    with pytest.raises(ResearchPackageError):
        LocalizationDecision(
            "bad",
            "未知市场",
            "cn_futuer",
            "不可映射",
            ("source",),
            "unavailable",
            "not_sealable",
        )


def test_core_does_not_repeat_full_asset_enumerations() -> None:
    source_root = Path(__file__).parents[1] / "src/research_pipeline"
    taxonomy_path = source_root / "platform/asset_taxonomy.py"
    canonical = set(CANONICAL_ASSET_CLASSES)
    duplicates: list[str] = []
    for path in source_root.rglob("*.py"):
        if path == taxonomy_path:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.Tuple, ast.List, ast.Set)):
                continue
            values = {
                item.value
                for item in node.elts
                if isinstance(item, ast.Constant) and isinstance(item.value, str)
            }
            if len(values & canonical) >= 3:
                duplicates.append(f"{path.relative_to(source_root)}:{node.lineno}")
    assert duplicates == []
