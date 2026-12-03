from __future__ import annotations

from datetime import date
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from research_pipeline.application import grid_data
from research_pipeline.application.grid_data import _dataset_manifest_observations
from research_pipeline.data_plane import DataPlaneExecutionBudget, DatasetArtifactRef
from research_pipeline.data_plane.research_data_bundle import (
    RESEARCH_DATA_BUNDLE_CONTRACT,
    build_research_data_bundle,
    merge_research_data_bundles,
)
from research_pipeline.evidence import EvidenceContractError
from research_pipeline.platform import typed_canonical_hash


def test_data_node_formal_payload_excludes_runtime_measurement(
    tmp_path,
    monkeypatch,
) -> None:
    database = tmp_path / "data.duckdb"
    database.write_bytes(b"read-only-fixture")
    bundle = {
        "contract_version": RESEARCH_DATA_BUNDLE_CONTRACT,
        "bundle_hash": "a" * 64,
        "references": {},
        "admitted_plan_hashes": {},
        "database_fingerprints": [],
    }
    monkeypatch.setattr(grid_data, "load_execution_estimates", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(
        grid_data,
        "_materialize_or_load_data",
        lambda **_kwargs: bundle,
    )

    result = grid_data.execute_operator_graph_data(
        manifest={
            "root_seed": 7,
            "fixed_clock": "2026-09-27T00:00:00+08:00",
        },
        admitted_plans={},
        data_db=database,
        artifact_root=tmp_path / "artifacts",
        root_seed=7,
        fixed_clock="2026-09-27T00:00:00+08:00",
        execution_budget=DataPlaneExecutionBudget(256 * 1024 * 1024, 0, 1),
        scratch_root=tmp_path / "scratch",
    )

    assert "measurement" not in result
    assert result["data_bundle_hash"] == bundle["bundle_hash"]
    assert result["database_unchanged"] is True


def test_columnar_data_node_does_not_materialize_raw_minute_request(
    tmp_path,
    monkeypatch,
) -> None:
    plans = {
        "daily": SimpleNamespace(
            source_profile="source",
            plan_hash="1" * 64,
            minute_dataset_semantics_hash=None,
        ),
        "raw_minute": SimpleNamespace(
            source_profile="source",
            plan_hash="2" * 64,
            minute_dataset_semantics_hash="3" * 64,
        ),
    }
    monkeypatch.setattr("duckdb.connect", lambda *args, **kwargs: nullcontext())
    materialized = []
    estimate = object()
    budget = DataPlaneExecutionBudget(256 * 1024 * 1024, 0, 1)

    def fake_materialize_dataset_plan(
        *,
        plan,
        execution_estimate,
        execution_budget,
        scratch_root,
        **_,
    ):
        materialized.append(
            (
                plan.plan_hash,
                execution_estimate,
                execution_budget,
                scratch_root,
            )
        )
        return {
            "reference": {"plan_hash": plan.plan_hash},
            "database_fingerprint_after": {"size": 1, "mtime_ns": 2},
        }

    verified = []
    monkeypatch.setattr(
        grid_data,
        "materialize_dataset_plan",
        fake_materialize_dataset_plan,
    )
    monkeypatch.setattr(
        grid_data,
        "_verify_data_bundle",
        lambda payload, admitted_plans, _: verified.append(
            (payload, tuple(sorted(admitted_plans)))
        ),
    )

    payload = grid_data._materialize_or_load_data(
        persist_inputs=True,
        admitted_plans=plans,
        execution_estimates={"daily": estimate},
        database=tmp_path / "data.duckdb",
        source_databases={"source": tmp_path / "data.duckdb"},
        artifact_root=tmp_path / "artifacts",
        execution_budget=budget,
        scratch_root=tmp_path / "scratch",
    )

    assert materialized == [
        (
            "1" * 64,
            estimate,
            budget,
            tmp_path / "scratch" / "daily",
        )
    ]
    assert payload["contract_version"] == RESEARCH_DATA_BUNDLE_CONTRACT
    assert set(payload["references"]) == {"daily"}
    assert set(payload["admitted_plan_hashes"]) == {"daily"}
    assert verified[0][1] == ("daily",)


def test_mixed_minute_and_columnar_external_bundles_merge() -> None:
    daily_reference = {"contract_version": "dataset-artifact-ref-v1", "id": "daily"}
    daily_bundle = build_research_data_bundle(
        admitted_plan_hashes={"daily": "1" * 64},
        references={"daily": daily_reference},
        database_fingerprints=({"size": 1, "mtime_ns": 2},),
    )
    minute_reference = {
        "contract_version": "partitioned-dataset-ref",
        "dataset_id": "minute/test",
    }
    minute_bundle = build_research_data_bundle(
        admitted_plan_hashes={"raw_minute": "3" * 64},
        references={"raw_minute": minute_reference},
    )

    combined = merge_research_data_bundles((daily_bundle, minute_bundle))
    assert combined["contract_version"] == RESEARCH_DATA_BUNDLE_CONTRACT
    assert combined["references"] == {
        "daily": daily_reference,
        "raw_minute": minute_reference,
    }
    assert combined["admitted_plan_hashes"] == {
        "daily": "1" * 64,
        "raw_minute": "3" * 64,
    }
    assert combined["database_fingerprints"] == [{"size": 1, "mtime_ns": 2}]


def test_data_bundle_merge_rejects_conflicting_request() -> None:
    left = build_research_data_bundle(
        admitted_plan_hashes={"daily": "1" * 64},
        references={"daily": {"kind": "columnar"}},
    )
    right = build_research_data_bundle(
        admitted_plan_hashes={"daily": "2" * 64},
        references={"daily": {"kind": "columnar"}},
    )

    with pytest.raises(ValueError, match="request_id 出现冲突"):
        merge_research_data_bundles((left, right))
