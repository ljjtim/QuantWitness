from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from contextlib import AbstractContextManager
from datetime import date
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from research_pipeline.catalog import CompiledCatalog, DriftAttestation, PolicyContract
from factor_contracts import (
    FactorEvidenceBinding,
    FactorImplementationBinding,
    FactorPublicationBinding,
    FactorStorageBinding,
    canonical_json,
    factor_catalog_hash,
)
from research_pipeline.data_plane import factor_publication as publication_module
from research_pipeline.data_plane import service as service_module
from research_pipeline.data_plane import (
    DateRangeV1,
    QueryBudget,
    QueryIR,
    QueryPurpose,
    SortKey,
    UniverseSelection,
    admit_query,
)
from research_pipeline.data_plane.errors import SnapshotIntegrityError


CATALOG_PAYLOAD = {
    "snapshot_version": "factor-catalog-snapshot-v1",
    "recipes": [{"factor_id": "alpha101.alpha001"}],
    "sources": [{"source_reference_id": "source.alpha101"}],
}
CATALOG_HASH = factor_catalog_hash(
    CATALOG_PAYLOAD["recipes"],
    CATALOG_PAYLOAD["sources"],
)


def _evidence() -> FactorEvidenceBinding:
    return FactorEvidenceBinding(
        recipe_count=1,
        enabled_recipe_count=1,
        dependency_count=0,
        recipe_step_count=0,
        source_reference_count=1,
        quality_record_count=1,
        quality_status_counts=(("not_evaluated", 1),),
        numeric_anomaly_count=0,
        numeric_anomaly_reason_counts=(),
        verified_relations=(),
    )


def _binding() -> FactorPublicationBinding:
    return FactorPublicationBinding(
        publication_id="publication-1",
        compute_run_id="run-1",
        catalog_hash=CATALOG_HASH,
        published_at="2026-09-17 02:23:27",
        date_start="2005-01-04",
        date_end="2026-09-11",
        factor_count=1,
        row_count=10,
        schema_version="factor-db-v2",
        availability_policy_ref="available.factor_publication.v1",
        revision_policy_ref="revision.factor_publication.v1",
        implementation=FactorImplementationBinding(
            source_database_identity="1" * 64,
            formula_catalog_hash=CATALOG_HASH,
            code_commit="commit-1",
            compute_code_hash="4" * 64,
            manifest_hash="2" * 64,
        ),
        storage=(
            FactorStorageBinding(
                storage_table="alpha101_daily",
                content_hash="3" * 64,
                date_start="2005-01-04",
                date_end="2026-09-11",
            ),
        ),
        evidence=_evidence(),
    )


class _Result:
    def __init__(self, *, one=None, all_rows=None) -> None:
        self.one = one
        self.all_rows = all_rows

    def fetchone(self):
        return self.one

    def fetchall(self):
        return self.all_rows


class _Connection(AbstractContextManager):
    def __init__(self, *, snapshot_hash: str = CATALOG_HASH) -> None:
        self.snapshot_hash = snapshot_hash

    def __exit__(self, exc_type, exc, traceback) -> bool:
        return False

    def execute(self, sql, parameters=None):
        normalized = " ".join(sql.split())
        if "FROM factor_schema_version" in normalized:
            return _Result(one=("factor-db-v2",))
        if "FROM factor_storage_state" in normalized and "count(*)" in normalized:
            return _Result(one=(0,))
        if "FROM factor_storage_state" in normalized:
            return _Result(
                one=(
                    "alpha101_daily", "3" * 64, "2005-01-04", "2026-09-11",
                    "publication-1", self.snapshot_hash,
                )
            )
        if "FROM factor_publication" in normalized:
            return _Result(
                one=(
                    "publication-1", "run-1", "2026-09-17 02:23:27",
                    self.snapshot_hash, "2005-01-04", "2026-09-11", 1, 10,
                    "published",
                )
            )
        if "FROM factor_compute_run" in normalized:
            return _Result(
                one=(
                    "1" * 64,
                    self.snapshot_hash,
                    "commit-1",
                    "2" * 64,
                    "validated",
                    "audit",
                )
            )
        if "FROM factor_catalog_snapshot" in normalized:
            return _Result(all_rows=[(canonical_json(CATALOG_PAYLOAD),)])
        raise AssertionError(normalized)


def test_observe_factor_publication_rebuilds_the_typed_identity(monkeypatch):
    monkeypatch.setattr(
        publication_module,
        "_read_compute_code_hash",
        lambda *args, **kwargs: "4" * 64,
    )
    monkeypatch.setattr(
        publication_module,
        "_require_catalog_relations",
        lambda *args, **kwargs: _evidence(),
    )
    monkeypatch.setitem(
        __import__("sys").modules,
        "duckdb",
        SimpleNamespace(connect=lambda *args, **kwargs: _Connection()),
    )

    actual = publication_module.observe_factor_publication(
        "ignored.duckdb",
        storage_table="alpha101_daily",
        acquire_lease=False,
    )

    assert actual == _binding()
    assert FactorPublicationBinding.from_dict(actual.to_dict()) == actual


def test_observe_factor_publication_rejects_catalog_body_drift(monkeypatch):
    monkeypatch.setattr(
        publication_module,
        "_read_compute_code_hash",
        lambda *args, **kwargs: "4" * 64,
    )
    monkeypatch.setattr(
        publication_module,
        "_require_catalog_relations",
        lambda *args, **kwargs: _evidence(),
    )
    monkeypatch.setitem(
        __import__("sys").modules,
        "duckdb",
        SimpleNamespace(connect=lambda *args, **kwargs: _Connection(snapshot_hash="4" * 64)),
    )

    with pytest.raises(SnapshotIntegrityError, match="Catalog正文无法复验"):
        publication_module.observe_factor_publication(
            "ignored.duckdb",
            storage_table="alpha101_daily",
            acquire_lease=False,
        )


def _audit_files(tmp_path: Path):
    identity = {
        "source_identity_hash": "1" * 64,
        "catalog_hash": CATALOG_HASH,
        "code_commit": "commit-1",
        "compute_code_hash": "4" * 64,
    }
    payloads = {
        "expected_manifest.json": {"publication_id": "publication-1"},
        "work_manifest.json": {"tables": [{"target_table": "alpha101_daily"}]},
        "next_manifest.json": {"tables": [{"target_table": "alpha101_daily"}]},
        "audit_report.json": {"status": "pass"},
        "compute_evidence.json": {"identity": identity},
    }
    for name, payload in payloads.items():
        (tmp_path / name).write_text(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2),
            encoding="utf-8",
        )
    audit_identity = {
        "expected_manifest": payloads["expected_manifest.json"],
        "work_manifest": payloads["work_manifest.json"]["tables"],
        "next_manifest": payloads["next_manifest.json"]["tables"],
        "audit_report": payloads["audit_report.json"],
        "compute_evidence": payloads["compute_evidence.json"],
    }
    manifest_hash = hashlib.sha256(
        canonical_json(audit_identity).encode("utf-8")
    ).hexdigest()

    return payloads, manifest_hash


def test_compute_code_hash_is_authenticated_by_the_database_manifest(tmp_path):
    payloads, manifest_hash = _audit_files(tmp_path)
    assert publication_module._read_compute_code_hash(
        tmp_path,
        expected_manifest_hash=manifest_hash,
        source_database_identity="1" * 64,
        catalog_hash=CATALOG_HASH,
        code_commit="commit-1",
    ) == "4" * 64

    payloads["compute_evidence.json"]["identity"]["compute_code_hash"] = "5" * 64
    (tmp_path / "compute_evidence.json").write_text(
        json.dumps(
            payloads["compute_evidence.json"],
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
        ),
        encoding="utf-8",
    )
    with pytest.raises(SnapshotIntegrityError, match="manifest_hash"):
        publication_module._read_compute_code_hash(
            tmp_path,
            expected_manifest_hash=manifest_hash,
            source_database_identity="1" * 64,
            catalog_hash=CATALOG_HASH,
            code_commit="commit-1",
        )


def test_factor_materialization_holds_one_lease_through_final_verification(
    monkeypatch, tmp_path: Path
):
    events: list[str] = []

    class _Lease(AbstractContextManager):
        def __init__(self, path) -> None:
            assert path == tmp_path / "factor.duckdb"

        def __enter__(self):
            events.append("lease-enter")
            return self

        def __exit__(self, exc_type, exc, traceback) -> bool:
            events.append("lease-exit")
            return False

    plan = SimpleNamespace(
        factor_publication=_binding(),
        object_name="alpha101_daily",
    )
    monkeypatch.setattr(service_module, "FactorReadLease", _Lease)
    monkeypatch.setattr(
        service_module,
        "require_factor_publication_unchanged",
        lambda *args, **kwargs: events.append("verify"),
    )
    monkeypatch.setattr(
        service_module,
        "_materialize_dataset_plan_locked",
        lambda **kwargs: events.append("materialize") or {"status": "pass"},
    )

    result = service_module.materialize_dataset_plan(
        plan=plan,
        data_db=tmp_path / "factor.duckdb",
        artifact_root=tmp_path / "artifacts",
        execution_budget=object(),
        execution_estimate=object(),
        scratch_root=tmp_path / "scratch",
    )

    assert result == {"status": "pass"}
    assert events == ["lease-enter", "verify", "materialize", "verify", "lease-exit"]


def test_factor_daily_plan_is_exclusive_until_the_next_consumer_session():
    catalog = load_synthetic_compiled_catalog()
    dataset = catalog.datasets["factor.alpha101.daily"]
    binding = catalog.binding_resolutions[
        ("factor.alpha101.daily", 2, "factor", "prod", 2)
    ]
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
        dataset_id="factor.alpha101.daily",
        dataset_version=2,
        field_ids=(
            "fld_alpha101_date",
            "fld_alpha101_code",
            "fld_alpha101_001",
        ),
        purpose=QueryPurpose.FEATURE,
        time_range=DateRangeV1(date(2026, 9, 10), date(2026, 9, 10)),
        universe=UniverseSelection(("000001.XSHE",)),
        filters=(),
        sort=tuple(SortKey(item) for item in dataset["primary_key"]),
        budget=QueryBudget(10, 1_000_000, 10),
        as_of="2026-09-11",
    )

    plan = admit_query(
        query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
        factor_publication=_binding(),
    )

    assert plan.temporal_selection.requires_consumer_binding is True
    assert plan.temporal_selection.visibility_filter.available_time_field == (
        "fld_alpha101_date"
    )
    assert plan.temporal_selection.visibility_filter.inclusive is False
    assert plan.bind_consumer_time(date(2026, 9, 10)).plan_hash != (
        plan.bind_consumer_time(date(2026, 9, 11)).plan_hash
    )


def test_proof_reuse_is_bound_to_live_lease_and_actual_bytes(tmp_path, monkeypatch):
    from contextlib import contextmanager
    import os

    from research_pipeline.data_plane import direct_sources as direct
    from research_pipeline.data_plane.verification_lifecycle import activate_artifact_verification
    from research_pipeline.runtime.project_causal_worker import CausalArchiveReaders

    _, manifest = _audit_files(tmp_path)
    active = []
    parsed = []
    mixed = False
    revision = "3" * 64

    class Connection(_Connection):
        def execute(self, sql, parameters=None):
            result = super().execute(sql, parameters)
            if "FROM factor_compute_run" in sql:
                result.one = (*result.one[:3], manifest, "validated", str(tmp_path))
            if "FROM factor_storage_state" in sql:
                if "count(*)" in sql:
                    result.one = (int(mixed),)
                else:
                    result.one = (result.one[0], revision, *result.one[2:])
            return result

    @contextmanager
    def lease(path):
        handle = SimpleNamespace(database_path=path, acquired=True)
        active.append(handle)
        try:
            yield handle
        finally:
            handle.acquired = False
            active.remove(handle)

    @contextmanager
    def connect(path):
        assert active[0].acquired
        with Connection() as db:
            active.append(db)
            try:
                yield db
            finally:
                active.remove(db)

    read = publication_module._read_compute_code_hash

    def parse(*args, **kwargs):
        parsed.append(kwargs["proof"])
        return read(*args, **kwargs)

    monkeypatch.setattr(direct, "FactorReadLease", lease)
    monkeypatch.setattr(direct, "open_direct_connection", connect)
    monkeypatch.setattr(publication_module, "_read_compute_code_hash", parse)
    monkeypatch.setattr(publication_module, "_require_catalog_relations", lambda *a, **kw: _evidence())
    database = tmp_path / "factor.duckdb"
    readers = CausalArchiveReaders()
    session = readers.verification.direct_reads

    def observe(scan=True):
        with direct._direct_read(database, True, scan=scan) as (db, proof):
            return publication_module.observe_factor_publication(
                database, storage_table="alpha101_daily", acquire_lease=False, connection=db, _proof=proof)

    try:
        with activate_artifact_verification(readers.verification):
            with session.work_item():
                expected = observe(False)
                assert observe() == observe() == expected
                assert len(parsed) == 1
                mixed = True
                with pytest.raises(SnapshotIntegrityError, match="混用"):
                    observe()
                mixed = False
                audit = tmp_path / "audit_report.json"
                original = audit.read_bytes()
                stat = audit.stat()
                audit.write_bytes(original.replace(b"pass", b"fail"))
                os.utime(audit, ns=(stat.st_atime_ns, stat.st_mtime_ns))
                with pytest.raises(SnapshotIntegrityError, match="审计文件发生变化"):
                    observe()
                audit.write_bytes(original)
            assert not active
            with pytest.raises(SnapshotIntegrityError, match="身份"):
                with session.work_item():
                    revision = "7" * 64
                    with direct._direct_read(database, True, scan=True) as (db, proof):
                        with pytest.raises(SnapshotIntegrityError, match="租约"):
                            publication_module.observe_factor_publication(
                                database, storage_table="alpha101_daily", acquire_lease=False,
                                connection=db, _proof=parsed[0])
                        publication_module.require_factor_publication_unchanged(
                            expected, database, storage_table="alpha101_daily", connection=db, proof=proof)
            assert len(parsed) == 2 and not active
    finally:
        readers.close()
