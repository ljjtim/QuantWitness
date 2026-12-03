from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
import pytest

from research_pipeline.research.statistics import StatisticsError, TestFamilyManifest, adjust_p_values


def _manifest(*, dependency: str = "independent_or_positive") -> TestFamilyManifest:
    return TestFamilyManifest("family", ("a", "b", "c", "failed"), "rank_ic", "greater", 0.05, dependency, datetime(2024, 1, 1, tzinfo=timezone.utc))


def test_bonferroni_holm_bh_by_known_values_and_monotonicity() -> None:
    values = [0.01, 0.04, 0.03, 1.0]
    manifest = _manifest()
    assert adjust_p_values(values, method="bonferroni", manifest=manifest).tolist() == pytest.approx([0.04, 0.16, 0.12, 1.0])
    assert adjust_p_values(values, method="holm", manifest=manifest).tolist() == pytest.approx([0.04, 0.09, 0.09, 1.0])
    bh = adjust_p_values(values, method="benjamini_hochberg", manifest=manifest)
    assert bh.tolist() == pytest.approx([0.04, 0.0533333333, 0.0533333333, 1.0])
    by = adjust_p_values(values, method="benjamini_yekutieli", manifest=_manifest(dependency="arbitrary"))
    assert np.all(by >= bh)


def test_family_must_be_frozen_complete_and_cannot_be_split_after_test() -> None:
    manifest = _manifest()
    manifest.require_complete_results(("failed", "c", "b", "a"))
    with pytest.raises(StatisticsError, match="完整检验族"):
        manifest.require_complete_results(("a", "b", "c"))
    with pytest.raises(StatisticsError, match="读取 test"):
        TestFamilyManifest("late", ("a", "b"), "metric", "greater", 0.05, "arbitrary", datetime.now(timezone.utc), stage="post_test")
    with pytest.raises(StatisticsError, match="alpha"):
        TestFamilyManifest("bad", ("a", "b"), "metric", "greater", 0.0, "arbitrary", datetime.now(timezone.utc))


def test_bh_rejects_unjustified_dependency_assumption() -> None:
    with pytest.raises(StatisticsError, match="BH"):
        adjust_p_values([0.1, 0.2, 0.3, 0.4], method="benjamini_hochberg", manifest=_manifest(dependency="arbitrary"))


def test_single_predeclared_candidate_keeps_identity_adjustment() -> None:
    family = TestFamilyManifest(
        "single", ("a",), "metric", "two_sided", 0.05, "arbitrary",
        datetime.now(timezone.utc),
    )
    assert adjust_p_values([0.03], method="holm", manifest=family).tolist() == [0.03]


def test_holm_blocks_window_wise_false_significance() -> None:
    family = TestFamilyManifest(
        "event-window", ("-1", "0", "1", "2", "3"),
        "average_abnormal_return", "two_sided", 0.05, "arbitrary",
        datetime.now(timezone.utc),
    )

    adjusted = adjust_p_values([0.02] * 5, method="holm", manifest=family)

    assert adjusted.tolist() == pytest.approx([0.1] * 5)
    assert not np.any(adjusted <= family.alpha)
