from __future__ import annotations

from dataclasses import dataclass
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.application import grid_data as execution
from research_pipeline.data_plane import (
    DataPlaneExecutionBudget,
    DataPlaneRequestExecutionError,
    DatasetArtifactRef,
)
from research_pipeline.platform import canonical_json, typed_canonical_hash


@dataclass(frozen=True)
class _QueryBudget:
    def to_dict(self) -> dict[str, int]:
        return {"max_rows": 10}


def _plan(request_id: str, digest_character: str):
    return SimpleNamespace(
        request_id=request_id,
        source_profile="source",
        plan_hash=digest_character * 64,
        minute_dataset_semantics_hash=None,
        binding_id=f"binding-{request_id}",
        object_name=f"table_{request_id}",
        query=SimpleNamespace(
            dataset_id=f"dataset.{request_id}",
            budget=_QueryBudget(),
        ),
    )


def _plans(*, second_digest: str = "2") -> dict[str, object]:
    return {
        "request-1": _plan("request-1", "1"),
        "request-2": _plan("request-2", second_digest),
        "request-3": _plan("request-3", "3"),
    }


def _publish_reference(artifact_root: str | Path, plan: object) -> DatasetArtifactRef:
    root = Path(artifact_root).resolve()
    snapshot = root / "snapshots" / plan.request_id / plan.plan_hash[:12]
    snapshot.mkdir(parents=True, exist_ok=True)
    parquet = snapshot / "part-00000.parquet"
    table = pa.table({"request_id": [plan.request_id], "value": [1]})
    pq.write_table(table, parquet)
    source_revision_hash = "a" * 64
    unsigned = {
        "contract_version": "physical-snapshot-v1",
        "admitted_plan_hash": plan.plan_hash,
        "schema_hash": typed_canonical_hash(str(table.schema)),
        "source_revision_hash": source_revision_hash,
        "row_count": 1,
        "files": [
            {
                "relative_path": parquet.name,
                "size": parquet.stat().st_size,
                "sha256": hashlib.sha256(parquet.read_bytes()).hexdigest(),
            }
        ],
    }
    physical_snapshot_id = typed_canonical_hash(unsigned)
    manifest = {**unsigned, "physical_snapshot_id": physical_snapshot_id}
    (snapshot / "manifest.json").write_text(
        canonical_json(manifest),
        encoding="utf-8",
    )
    (snapshot / "COMMITTED").write_text(physical_snapshot_id, encoding="utf-8")
    return DatasetArtifactRef(
        relative_path=snapshot.relative_to(root).as_posix(),
        physical_snapshot_id=physical_snapshot_id,
        manifest_hash=typed_canonical_hash(manifest),
        schema_hash=str(manifest["schema_hash"]),
        source_revision_hash=source_revision_hash,
        partitions=(parquet.name,),
    )


def _runner(monkeypatch, calls: list[str], failures: set[str]):
    monkeypatch.setattr("duckdb.connect", lambda *args, **kwargs: nullcontext())

    def materialize(*, plan, artifact_root, **_):
        calls.append(plan.request_id)
        if plan.request_id in failures:
            failures.remove(plan.request_id)
            raise RuntimeError(f"injected-{plan.request_id}")
        reference = _publish_reference(artifact_root, plan)
        return {
            "reference": reference.to_dict(),
            "database_fingerprint_after": {"size": 100, "mtime_ns": 200},
        }

    monkeypatch.setattr(execution, "materialize_dataset_plan", materialize)


def _execute(
    tmp_path: Path,
    *,
    plans: dict[str, object],
) -> dict[str, object]:
    return execution._materialize_or_load_data(
        persist_inputs=True,
        admitted_plans=plans,
        execution_estimates={request_id: object() for request_id in plans},
        database=tmp_path / "source.duckdb",
        source_databases={"source": tmp_path / "source.duckdb"},
        artifact_root=tmp_path / "artifacts",
        execution_budget=DataPlaneExecutionBudget(256 * 1024 * 1024, 0, 1),
        scratch_root=tmp_path / "scratch",
        partial_index_path=tmp_path / "request-recovery" / "partial-index.json",
    )


def test_resume_after_third_request_failure_does_not_rescan_first_two(
    tmp_path: Path,
    monkeypatch,
) -> None:
    calls: list[str] = []
    _runner(monkeypatch, calls, {"request-3"})

    with pytest.raises(DataPlaneRequestExecutionError) as captured:
        _execute(tmp_path, plans=_plans())
    assert calls == ["request-1", "request-2", "request-3"]
    assert captured.value.failure_payload["completed_request_ids"] == [
        "request-1",
        "request-2",
    ]
    partial = json.loads(
        (tmp_path / "request-recovery" / "partial-index.json").read_text(
            encoding="utf-8"
        )
    )
    assert set(partial) == {"contract_version", "requests"}
    assert set(partial["requests"]) == {"request-1", "request-2"}

    calls.clear()
    resumed = _execute(tmp_path, plans=_plans())
    assert calls == ["request-3"]
    assert set(resumed["references"]) == {
        "request-1",
        "request-2",
        "request-3",
    }


@pytest.mark.parametrize("change", ["plan", "partial"])
def test_changed_or_corrupt_partial_reexecutes_only_affected_request(
    tmp_path: Path,
    monkeypatch,
    change: str,
) -> None:
    calls: list[str] = []
    _runner(monkeypatch, calls, set())
    _execute(tmp_path, plans=_plans())
    calls.clear()
    current_plans = _plans()
    partial_path = tmp_path / "request-recovery" / "partial-index.json"
    partial = json.loads(partial_path.read_text(encoding="utf-8"))
    if change == "plan":
        current_plans = _plans(second_digest="4")
    else:
        partial["requests"]["request-2"]["reference"]["schema_hash"] = "0" * 64
        partial_path.write_text(canonical_json(partial), encoding="utf-8")

    result = _execute(tmp_path, plans=current_plans)

    assert calls == ["request-2"]
    assert result["admitted_plan_hashes"]["request-2"] == (
        current_plans["request-2"].plan_hash
    )


def test_resumed_bundle_matches_single_successful_run_identity(
    tmp_path: Path,
    monkeypatch,
) -> None:
    calls: list[str] = []
    _runner(monkeypatch, calls, {"request-3"})
    resumed_root = tmp_path / "resumed"
    with pytest.raises(DataPlaneRequestExecutionError):
        _execute(resumed_root, plans=_plans())
    resumed = _execute(resumed_root, plans=_plans())

    clean_root = tmp_path / "clean"
    clean = _execute(clean_root, plans=_plans())

    assert resumed == clean
    assert resumed["bundle_hash"] == clean["bundle_hash"]


@pytest.mark.parametrize("interrupt", [False, True])
def test_old_partial_index_recomputes_and_can_resume_current_requests(
    tmp_path: Path, monkeypatch, interrupt: bool,
) -> None:
    calls: list[str] = []
    failures: set[str] = set()
    _runner(monkeypatch, calls, failures)
    _execute(tmp_path, plans=_plans())
    path = tmp_path / "request-recovery" / "partial-index.json"
    old = json.loads(path.read_text(encoding="utf-8"))
    old["contract_version"] = "data-request-partial-index-v1"
    path.write_text(canonical_json(old), encoding="utf-8")
    assert execution._load_request_partial_index(path) == {}
    calls.clear()
    if interrupt:
        failures.add("request-2")
        with pytest.raises(DataPlaneRequestExecutionError):
            _execute(tmp_path, plans=_plans())
        assert calls == ["request-1", "request-2"]
        current = json.loads(path.read_text(encoding="utf-8"))
        assert current["contract_version"] == "data-request-partial-index-v2"
        assert set(current["requests"]) == {"request-1"}
        calls.clear()
    result = _execute(tmp_path, plans=_plans())
    assert calls == (["request-2", "request-3"] if interrupt else list(_plans()))
    assert set(result["references"]) == set(_plans())
    current = json.loads(path.read_text(encoding="utf-8"))
    assert current["contract_version"] == "data-request-partial-index-v2"
    calls.clear()
    _execute(tmp_path, plans=_plans())
    assert calls == []
