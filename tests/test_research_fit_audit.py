from __future__ import annotations

import pandas as pd
import pytest

from research_pipeline.research.validation import (
    ValidationError,
    bind_fit_artifact,
    build_seed_manifest,
    build_walk_forward,
    issue_fit_scope,
)


def _manifest():
    sessions = pd.bdate_range("2024-01-02", periods=20)
    samples = pd.DataFrame({"sample_id": [f"s{i}" for i in range(20)], "observation_time": sessions + pd.Timedelta(hours=15), "label_start": sessions + pd.Timedelta(hours=16), "label_end": sessions + pd.Timedelta(days=1, hours=16)})
    return build_walk_forward(samples, calendar=sessions, train_sessions=8, validation_sessions=3, test_sessions=2, step_sessions=5)


def test_fit_scope_binds_train_columns_code_environment_and_seed() -> None:
    manifest = _manifest()
    seeds = build_seed_manifest(root_seed=7, research_identity_hash="research", component_ids=("scaler", "model"))
    certificate = issue_fit_scope(component_id="scaler", component_kind="transformer", split_manifest=manifest, fold_id=manifest.folds[0].fold_id, input_columns=("x1", "x2"), parameters={"with_mean": True}, code_hash="code", environment_hash="env", seed_manifest=seeds)
    binding = bind_fit_artifact(certificate, actual_fit_ids=certificate.allowed_fit_ids, output_artifact_hash="artifact")
    assert binding.certificate_hash == certificate.certificate_hash
    assert len(binding.binding_hash) == 64


def test_full_sample_fit_and_test_early_stopping_are_rejected() -> None:
    manifest = _manifest()
    seeds = build_seed_manifest(root_seed=7, research_identity_hash="research", component_ids=("model",))
    certificate = issue_fit_scope(component_id="model", component_kind="early_stopping_model", split_manifest=manifest, fold_id=manifest.folds[0].fold_id, input_columns=("x",), parameters={}, code_hash="code", environment_hash="env", seed_manifest=seeds)
    with pytest.raises(ValidationError, match="训练范围"):
        bind_fit_artifact(certificate, actual_fit_ids=(*certificate.allowed_fit_ids, *manifest.folds[0].test_ids), output_artifact_hash="bad")
    with pytest.raises(ValidationError, match="inner validation"):
        bind_fit_artifact(certificate, actual_fit_ids=certificate.allowed_fit_ids, actual_early_stopping_ids=manifest.folds[0].test_ids, output_artifact_hash="bad")


def test_unregistered_random_component_is_rejected_and_seed_is_deterministic() -> None:
    first = build_seed_manifest(root_seed=7, research_identity_hash="research", component_ids=("loader", "model"))
    second = build_seed_manifest(root_seed=7, research_identity_hash="research", component_ids=("model", "loader"))
    assert first == second
    with pytest.raises(ValidationError, match="未登记 seed"):
        first.require_components(("bootstrap",))
