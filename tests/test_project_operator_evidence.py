from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from research_pipeline.results import (
    ResultContractError, ResultStore, compare_results, export_result,
    load_result_context, render_result_report,
)
from research_pipeline.runtime.operator_registry import (
    admitted_implementation_manifest_hash,
)

from test_generic_lifecycle import _run_to_result
from test_project_operator_runtime import _registry


def test_project_identity_survives_result_report_compare_and_export(
    tmp_path: Path,
) -> None:
    registry = _registry(tmp_path / "extension", "parquet")
    implementation_hash = admitted_implementation_manifest_hash(registry)
    _, run_root, result_root, bundle, result_directory, _ = _run_to_result(
        tmp_path,
        "analyst-revision",
        implementation_manifest_hash=implementation_hash,
    )
    context = load_result_context(result_directory, result_store=result_root)

    assert bundle.implementation_manifest_hash == implementation_hash
    assert context.snapshot.bundle.implementation_manifest_hash == implementation_hash
    assert "research_observation" in render_result_report(context)
    comparison = compare_results(context, context)
    assert comparison.comparable
    assert comparison.left_result_id == comparison.right_result_id == bundle.result_id

    shutil.rmtree(run_root)
    loaded = load_result_context(
        result_directory,
        result_store=result_root,
    )
    exported = export_result(loaded, tmp_path / "exported")
    assert ResultStore(tmp_path / "exported", create=False).verify(exported)


def test_project_result_tamper_and_implementation_drift_fail_closed(
    tmp_path: Path,
) -> None:
    first_registry = _registry(tmp_path / "first-extension", "parquet")
    first_hash = admitted_implementation_manifest_hash(first_registry)
    _, _, first_store, first_bundle, first_directory, _ = _run_to_result(
        tmp_path / "first",
        "analyst-revision",
        implementation_manifest_hash=first_hash,
    )
    table_path = first_directory / next(iter(first_bundle.tables[0].files))
    with table_path.open("ab") as handle:
        handle.write(b"tamper")
    with pytest.raises(ResultContractError):
        load_result_context(first_directory, result_store=first_store)

    second_registry = _registry(tmp_path / "second-extension", "parquet-v2")
    second_hash = admitted_implementation_manifest_hash(second_registry)
    _, _, _, second_bundle, _, _ = _run_to_result(
        tmp_path / "second",
        "analyst-revision",
        implementation_manifest_hash=second_hash,
    )
    assert second_hash != first_hash
    assert second_bundle.implementation_manifest_hash == second_hash
    assert second_bundle.result_id != first_bundle.result_id
