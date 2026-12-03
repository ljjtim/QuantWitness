from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from dataclasses import replace
from datetime import datetime
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.catalog import CompiledCatalog, DriftAttestation, PolicyContract
from research_pipeline.data_plane import (
    QUERY_IR_V2_VERSION,
    InstantRangeV2,
    PartitionedDatasetResolver,
    QueryBudget,
    QueryIR,
    QueryPurpose,
    SnapshotIntegrityError,
    SortKey,
    UniverseSelection,
    admit_query,
    build_minute_partitioned_dataset,
    build_minute_scan_plan,
)
from research_pipeline.domain import load_session_policy_bundle
def _admitted_index_plan(
    *,
    batch_size: int = 2,
    field_ids: tuple[str, ...] | None = None,
    sort_fields: tuple[str, ...] | None = None,
    start_at: str = "2024-01-02T09:31:00+08:00",
    end_at: str = "2024-01-02T09:36:00+08:00",
    as_of: str = "2024-01-02T09:35:00+08:00",
) -> object:
    catalog = load_synthetic_compiled_catalog()
    dataset_id = "cn_index.minute_bar"
    dataset = catalog.datasets[dataset_id]
    binding = next(
        item for item in catalog.bindings.values() if item["dataset_id"] == dataset_id
    )
    drift = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        drift.content_hash,
        True,
    )
    query = QueryIR(
        dataset_id,
        dataset["dataset_version"],
        field_ids or tuple(dataset["fields"]),
        QueryPurpose.FEATURE,
        InstantRangeV2(
            datetime.fromisoformat(start_at),
            datetime.fromisoformat(end_at),
        ),
        UniverseSelection(("000300.XSHG",), None),
        (),
        tuple(
            SortKey(item)
            for item in (sort_fields or tuple(dataset["primary_key"]))
        ),
        QueryBudget(20, 1_000_000, batch_size=batch_size),
        adjustment="raw",
        as_of=as_of,
        ir_version=QUERY_IR_V2_VERSION,
    )
    return admit_query(
        query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )


def test_composite_primary_key_allows_declared_stable_sort_order() -> None:
    plan = _admitted_index_plan(
        sort_fields=("fld_index_minute_dt", "fld_index_minute_code"),
    )

    assert tuple(item.field_id for item in plan.query.sort) == (
        "fld_index_minute_dt",
        "fld_index_minute_code",
    )


def test_three_column_query_builds_126_month_partition_references(tmp_path) -> None:
    source = tmp_path / "index"
    schema = pa.schema(
        [
            ("code", pa.string()),
            ("dt", pa.timestamp("us")),
            ("open", pa.float64()),
            ("close", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("volume", pa.float64()),
            ("money", pa.float64()),
            ("avg", pa.float64()),
        ]
    )
    first = source / "year=2012" / "month=12" / "data.parquet"
    first.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{
        "code": "000300.XSHG",
        "dt": datetime(2012, 12, 3, 9, 31),
        "open": 10.0,
        "close": 10.1,
        "high": 10.2,
        "low": 9.9,
        "volume": 100.0,
        "money": 1_000.0,
        "avg": 10.0,
    }], schema=schema), first)
    for offset in range(1, 126):
        absolute_month = 11 + offset
        year, month_index = divmod(absolute_month, 12)
        target = (
            source
            / f"year={2012 + year:04d}"
            / f"month={month_index + 1:02d}"
            / "data.parquet"
        )
        target.parent.mkdir(parents=True)
        shutil.copyfile(first, target)

    admitted = _admitted_index_plan(
        field_ids=(
            "fld_index_minute_dt",
            "fld_index_minute_code",
            "fld_index_minute_volume",
        ),
        sort_fields=("fld_index_minute_dt", "fld_index_minute_code"),
        start_at="2012-12-01T00:00:00+08:00",
        end_at="2023-06-01T00:00:00+08:00",
        as_of="2023-06-02T09:30:00+08:00",
    )
    plan = build_minute_scan_plan(
        admitted,
        source=source,
        allowed_root=tmp_path,
    )

    assert plan.source_columns == ("code", "dt", "volume")
    assert len(plan.partitions) == 126
    assert plan.partitions[0].relative_path == "index/year=2012/month=12/data.parquet"
    assert plan.partitions[-1].relative_path == "index/year=2023/month=05/data.parquet"
    reference = build_minute_partitioned_dataset(plan)
    assert reference.allowed_columns == ("code", "dt", "volume")
    assert len(reference.partitions) == 126
    assert reference.partitions[0].partition_key == "2012-12"
    assert reference.partitions[-1].partition_key == "2023-05"
    assert {item.source_kind for item in reference.partitions} == {"catalog_raw"}


def test_parquet_path_containment_and_schema_drift_fail_closed(tmp_path) -> None:
    allowed = tmp_path / "allowed"
    source = allowed / "index/year=2024/month=01"
    outside = tmp_path / "outside/index"
    source.mkdir(parents=True)
    outside.mkdir(parents=True)
    schema = pa.schema(
        [
            ("code", pa.string()),
            ("dt", pa.timestamp("us")),
            ("open", pa.float64()),
            ("close", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("volume", pa.float64()),
            ("money", pa.float64()),
            ("avg", pa.float64()),
        ]
    )
    row = {
        "code": "000300.XSHG",
        "dt": datetime(2024, 1, 2, 9, 31),
        "open": 1.0,
        "close": 1.0,
        "high": 1.0,
        "low": 1.0,
        "volume": 1.0,
        "money": 1.0,
        "avg": 1.0,
    }
    target = source / "data.parquet"
    pq.write_table(pa.Table.from_pylist([row], schema=schema), target)
    with pytest.raises(SnapshotIntegrityError, match="越出"):
        build_minute_scan_plan(
            _admitted_index_plan(),
            source=outside,
            allowed_root=allowed,
        )

    plan = build_minute_scan_plan(
        _admitted_index_plan(),
        source=allowed / "index",
        allowed_root=allowed,
    )
    reference = build_minute_partitioned_dataset(plan)
    assert "minute_session_bundle_hash" not in reference.lineage
    future_plan = replace(
        plan,
        source_relative_path="futures",
        minute_asset_class="cn_future",
        partitions=tuple(
            replace(item, relative_path=item.relative_path.replace("index/", "futures/", 1))
            for item in plan.partitions
        ),
    )
    future_reference = build_minute_partitioned_dataset(future_plan)
    assert "minute_session_bundle_hash" not in future_reference.lineage
    scope = {
        "contract_version": "minute-scope-input-v1",
        "name": "market",
        "calendar_hash": load_session_policy_bundle().bundle_hash,
        "rules_hash": "a" * 64,
    }
    future_reference = build_minute_partitioned_dataset(replace(future_plan, minute_scope=scope))
    assert future_reference.lineage["minute_scope"] == scope
    assert future_reference.lineage["minute_session_bundle_hash"] == (
        load_session_policy_bundle().bundle_hash
    )
    drifted = schema.set(2, pa.field("open", pa.float32()))
    pq.write_table(pa.Table.from_pylist([row], schema=drifted), target)
    with pytest.raises(SnapshotIntegrityError, match="漂移"):
        PartitionedDatasetResolver({"minute_data": allowed}).resolve_partition(
            reference,
            "2024-01",
        )
