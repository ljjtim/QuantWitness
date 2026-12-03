from __future__ import annotations

from datetime import datetime, timezone

import pytest

from research_pipeline.research import (
    EstimandSpec,
    FeatureSetArtifact,
    HypothesisSpec,
    LabelArtifact,
    ResearchSemantics,
    ResearchSemanticsError,
    ResearchTimeWindow,
)


HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
HASH_D = "d" * 64


def _dt(day: int, hour: int = 15) -> datetime:
    return datetime(2024, 1, day, hour, tzinfo=timezone.utc)


def _feature(*, available_at: datetime | None = None, order=("winsorize", "standardize")):
    return FeatureSetArtifact.build(
        feature_id="feature.alpha",
        artifact_id="artifact.feature.alpha",
        entity_keys=("date", "instrument"),
        value_fields=("factor_value",),
        time_window=ResearchTimeWindow(
            observation_at=_dt(5),
            available_at=available_at or _dt(5),
            window_start=_dt(1),
            window_end=_dt(5),
        ),
        schema_hash=HASH_A,
        transform_lineage_hash=HASH_B,
        source_revision_hash=HASH_C,
        preprocessing_order=order,
    )


def _label(*, revision_policy: str = "point_in_time"):
    return LabelArtifact.build(
        label_id="label.forward_return",
        artifact_id="artifact.label.forward_return",
        entity_keys=("date", "instrument"),
        value_field="forward_return",
        time_window=ResearchTimeWindow(
            observation_at=_dt(5),
            available_at=_dt(8),
            window_start=_dt(6),
            window_end=_dt(8),
        ),
        schema_hash=HASH_A,
        source_lineage_hash=HASH_B,
        source_revision_hash=HASH_C,
        visibility_policy_hash=HASH_D,
        revision_policy=revision_policy,
        training_only=True,
    )


def _estimand():
    return EstimandSpec.build(
        estimand_id="estimand.factor.ic",
        label_id="label.forward_return",
        population="cn.equity.universe",
        sample_policy="pit.eligible.cross_section",
        statistic="rank.ic.mean",
        unit="correlation",
        direction="positive",
        metric_refs=("factor.rank_ic_mean@1.0.0",),
    )


def _semantics(*, feature=None, hypothesis_kind="primary"):
    hypothesis = HypothesisSpec.build(
        hypothesis_id="hypothesis.factor.positive_ic",
        estimand_id="estimand.factor.ic",
        hypothesis_kind=hypothesis_kind,
        direction="positive",
        primary_metric_ref="factor.rank_ic_mean@1.0.0",
        preregistration_hash=HASH_D if hypothesis_kind == "primary" else None,
        requested_claim_level="portfolio_simulation_candidate",
    )
    return ResearchSemantics.build(
        decision_at=_dt(5),
        features=(feature or _feature(),),
        labels=(_label(),),
        estimands=(_estimand(),),
        hypotheses=(hypothesis,),
    )


def test_research_semantics_round_trip_binds_times_identity_and_order() -> None:
    semantics = _semantics()
    restored = ResearchSemantics.from_dict(semantics.to_dict())
    assert restored == semantics
    assert restored.features[0].preprocessing_order == ("winsorize", "standardize")
    assert restored.metric_refs == ("factor.rank_ic_mean@1.0.0",)
    assert restored.claim_ceiling == "portfolio_simulation_candidate"


@pytest.mark.parametrize(
    ("artifact", "old_version", "message"),
    (
        (_feature(), "research-feature-set-artifact-v1", "FeatureSetArtifact 版本"),
        (_label(), "research-label-artifact-v1", "LabelArtifact 版本"),
    ),
)
def test_old_feature_and_label_contracts_are_rejected(
    artifact,
    old_version: str,
    message: str,
) -> None:
    payload = artifact.to_dict()
    payload["contract_version"] = old_version
    loader = (
        FeatureSetArtifact.from_dict
        if isinstance(artifact, FeatureSetArtifact)
        else LabelArtifact.from_dict
    )
    with pytest.raises(ResearchSemanticsError, match=message):
        loader(payload)


def test_future_feature_and_future_feature_window_fail_closed() -> None:
    with pytest.raises(ResearchSemanticsError, match="decision_at 后"):
        _semantics(feature=_feature(available_at=_dt(6)))
    with pytest.raises(ResearchSemanticsError, match="不得越过 observation_at"):
        FeatureSetArtifact.build(
            feature_id="feature.alpha",
            artifact_id="artifact.feature.alpha",
            entity_keys=("date", "instrument"),
            value_fields=("factor_value",),
            time_window=ResearchTimeWindow(_dt(5), _dt(6), _dt(1), _dt(6)),
            schema_hash=HASH_A,
            transform_lineage_hash=HASH_B,
            source_revision_hash=HASH_C,
            preprocessing_order=("winsorize",),
        )


def test_label_rejects_latest_revision_and_accepts_open_interval_metadata_boundary() -> None:
    with pytest.raises(ResearchSemanticsError, match="revision_policy"):
        _label(revision_policy="final_latest")
    label = LabelArtifact.build(
        label_id="label.forward_return",
        artifact_id="artifact.label.forward_return",
        entity_keys=("date", "instrument"),
        value_field="forward_return",
        time_window=ResearchTimeWindow(_dt(5), _dt(8), _dt(5), _dt(8)),
        schema_hash=HASH_A,
        source_lineage_hash=HASH_B,
        source_revision_hash=HASH_C,
        visibility_policy_hash=HASH_D,
        revision_policy="point_in_time",
        training_only=True,
    )
    assert label.time_window.window_start == label.time_window.observation_at


def test_label_accepts_explicit_current_snapshot_research_policy() -> None:
    label = _label(revision_policy="current_snapshot")

    assert LabelArtifact.from_dict(label.to_dict()) == label


def test_exploratory_hypothesis_automatically_lowers_claim_ceiling() -> None:
    semantics = _semantics(hypothesis_kind="exploratory")
    assert semantics.hypotheses[0].preregistration_hash is None
    assert semantics.claim_ceiling == "research_observation"


def test_preprocessing_order_and_estimand_change_semantics_identity() -> None:
    baseline = _semantics()
    changed_order = _semantics(feature=_feature(order=("standardize", "winsorize")))
    assert changed_order.semantics_hash != baseline.semantics_hash
    estimand = EstimandSpec.build(
        estimand_id="estimand.factor.ic",
        label_id="label.forward_return",
        population="cn.equity.universe",
        sample_policy="pit.eligible.cross_section",
        statistic="pearson.ic.mean",
        unit="correlation",
        direction="positive",
        metric_refs=("factor.rank_ic_mean@1.0.0",),
    )
    changed_estimand = ResearchSemantics.build(
        decision_at=_dt(5),
        features=(_feature(),),
        labels=(_label(),),
        estimands=(estimand,),
        hypotheses=baseline.hypotheses,
    )
    assert changed_estimand.semantics_hash != baseline.semantics_hash
