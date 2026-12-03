from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from dataclasses import replace
from datetime import date, datetime, timezone
from types import MappingProxyType, SimpleNamespace

import duckdb
import pyarrow as pa
import pytest

from research_pipeline.catalog import (
    CompiledCatalog,
    DriftAttestation,
    PolicyContract,
)
from research_pipeline.data_plane import (
    ArtifactResolver,
    DataPlaneExecutionBudget,
    QUERY_IR_V2_VERSION,
    DateRangeV1,
    DuckDBColumnarProvider,
    FilterOperator,
    FilterPredicate,
    InstantRangeV2,
    QueryBudget,
    QueryCatalogUnapprovedError,
    QueryIR,
    QueryIRInvalidError,
    QueryPurpose,
    SortKey,
    UniverseSelection,
    admit_query,
    build_dataset_artifact_ref,
    build_logical_snapshot,
    publish_parquet_snapshot,
    validate_table,
    verify_parquet_snapshot,
)
from research_pipeline.data_plane.admitted_plan_codec import admitted_plan_from_dict
from research_pipeline.data_plane.providers.sql import compile_duckdb_query
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
from research_pipeline.packages.compiler import compile_query_requests
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.operator_graph import _validate_query_clock_contract
from research_pipeline.packages.plan_contracts import QueryCompileResult
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.operator_contracts import OperatorNodeRecipe
from research_pipeline.runtime.operator_registry import _node_configuration_hash
from test_data_plane_provider_contract import _execution_estimate
CODE = "000300.XSHG"


def _execution_budget() -> DataPlaneExecutionBudget:
    return DataPlaneExecutionBudget(256 * 1024 * 1024, 0, 1)


def _catalog_inputs():
    catalog = load_synthetic_compiled_catalog()
    binding = catalog.bindings["cn_index.minute_bar.local.v1"]
    policy = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        policy.content_hash,
        True,
    )
    return catalog, binding, attestation


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _minute_query(
    *,
    start_at: str = "2024-01-02T09:31:00+08:00",
    end_at: str = "2024-01-02T09:35:00+08:00",
    as_of: str = "2024-01-02T09:32:00+08:00",
) -> QueryIR:
    return QueryIR(
        dataset_id="cn_index.minute_bar",
        dataset_version=2,
        field_ids=(
            "fld_index_minute_dt",
            "fld_index_minute_code",
            "fld_index_minute_close",
        ),
        purpose=QueryPurpose.FEATURE,
        time_range=InstantRangeV2(_instant(start_at), _instant(end_at)),
        universe=UniverseSelection((CODE,)),
        filters=(),
        sort=(
            SortKey("fld_index_minute_dt"),
            SortKey("fld_index_minute_code"),
        ),
        budget=QueryBudget(100, 1_000_000, 2),
        adjustment="raw",
        as_of=as_of,
        ir_version=QUERY_IR_V2_VERSION,
    )


def _minute_plan(**kwargs):
    catalog, binding, attestation = _catalog_inputs()
    query = _minute_query(**kwargs)
    return admit_query(
        query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )


def _physical_rows() -> dict[str, list[object]]:
    return {
        "dt": [
            datetime(2024, 1, 2, 9, 31),
            datetime(2024, 1, 2, 9, 32),
            datetime(2024, 1, 2, 9, 33),
            datetime(2024, 1, 2, 9, 35),
            datetime(2024, 1, 2, 11, 30),
            datetime(2024, 1, 2, 13, 1),
            datetime(2024, 1, 2, 21, 1),
            datetime(2024, 1, 3, 0, 1),
        ],
        "code": [CODE] * 8,
        "close": [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0],
    }


def test_compiler_compares_daily_local_cutoff_and_minute_absolute_instant() -> None:
    daily = QueryIR(
        dataset_id="daily.fixture",
        dataset_version=1,
        field_ids=("date", "code"),
        purpose=QueryPurpose.FEATURE,
        time_range=DateRangeV1(date(2024, 1, 1), date(2024, 1, 1)),
        universe=UniverseSelection((CODE,)),
        filters=(),
        sort=(SortKey("date"), SortKey("code")),
        budget=QueryBudget(100, 1_000_000),
        as_of="2024-01-01",
    )
    daily_result = QueryCompileResult(("daily",), (daily,))
    with pytest.raises(ResearchPackageError, match="2024-01-02T00:00:00-05:00"):
        _validate_query_clock_contract(
            daily_result,
            fixed_clock=_instant("2024-01-01T23:59:59-05:00"),
        )
    _validate_query_clock_contract(
        daily_result,
        fixed_clock=_instant("2024-01-02T00:00:00-05:00"),
    )

    minute_result = QueryCompileResult(("minute",), (_minute_query(),))
    with pytest.raises(ResearchPackageError, match="QueryIR as_of"):
        _validate_query_clock_contract(
            minute_result,
            fixed_clock=_instant("2024-01-02T01:31:59+00:00"),
        )
    _validate_query_clock_contract(
        minute_result,
        fixed_clock=_instant("2024-01-02T01:32:00+00:00"),
    )


def _write_sources(tmp_path):
    rows = _physical_rows()
    db = tmp_path / "minute.duckdb"
    with duckdb.connect(str(db)) as connection:
        connection.execute("CREATE TABLE min1_index(dt TIMESTAMP, code VARCHAR, close DOUBLE)")
        connection.executemany(
            "INSERT INTO min1_index VALUES (?, ?, ?)",
            list(zip(rows["dt"], rows["code"], rows["close"], strict=True)),
        )
    return db


def test_instant_range_is_timezone_aware_and_half_open() -> None:
    with pytest.raises(QueryIRInvalidError, match="带时区"):
        InstantRangeV2(datetime(2024, 1, 2, 9, 31), _instant("2024-01-02T09:32:00+08:00"))
    utc_range = InstantRangeV2(
        datetime(2024, 1, 2, 1, 31, tzinfo=timezone.utc),
        datetime(2024, 1, 2, 1, 32, tzinfo=timezone.utc),
    )
    assert utc_range.to_dict()["start_at"] == "2024-01-02T09:31:00.000000+08:00"
    new_york_range = InstantRangeV2(
        _instant("2024-01-02T14:31:00+00:00"),
        _instant("2024-01-02T14:32:00+00:00"),
        timezone="America/New_York",
    )
    assert new_york_range.to_dict() == {
        "contract_version": "instant-range-v2",
        "start_at": "2024-01-02T09:31:00.000000-05:00",
        "end_at": "2024-01-02T09:32:00.000000-05:00",
        "timezone": "America/New_York",
    }
    assert InstantRangeV2.from_dict(new_york_range.to_dict()) == new_york_range
    with pytest.raises(QueryIRInvalidError, match="IANA timezone"):
        InstantRangeV2(
            _instant("2024-01-02T09:31:00+08:00"),
            _instant("2024-01-02T09:32:00+08:00"),
            timezone="Mars/Olympus",
        )
    with pytest.raises(QueryIRInvalidError, match="非空半开区间"):
        InstantRangeV2(
            _instant("2024-01-02T09:31:00+08:00"),
            _instant("2024-01-02T09:31:00+08:00"),
        )
    with pytest.raises(QueryIRInvalidError, match="秒到微秒精度"):
        InstantRangeV2.from_dict(
            {
                "contract_version": "instant-range-v2",
                "start_at": "2024-01-02T09:31:00.1234567+08:00",
                "end_at": "2024-01-02T09:32:00+08:00",
                "timezone": "Asia/Shanghai",
            }
        )

    plan = _minute_plan(as_of="2024-01-02T09:35:00+08:00")
    sql, params = compile_duckdb_query(plan)
    assert '"dt" >= ?' in sql and '"dt" < ?' in sql
    assert '"dt" BETWEEN ? AND ?' not in sql
    assert params[:3] == [
        datetime(2024, 1, 2, 9, 31),
        datetime(2024, 1, 2, 9, 35),
        datetime(2024, 1, 2, 9, 35),
    ]
    assert plan.query.time_range.to_dict() == {
        "contract_version": "instant-range-v2",
        "start_at": "2024-01-02T09:31:00.000000+08:00",
        "end_at": "2024-01-02T09:35:00.000000+08:00",
        "timezone": "Asia/Shanghai",
    }


def test_source_timestamp_role_is_normalized_before_range_assertions(tmp_path) -> None:
    plan = _minute_plan(as_of="2024-01-02T09:35:00+08:00")
    db = _write_sources(tmp_path)
    with DuckDBColumnarProvider(db).open_stream(
        plan,
        execution_budget=_execution_budget(),
        execution_estimate=_execution_estimate(plan, _execution_budget()),
        scratch_root=tmp_path / "scratch",
    ) as stream:
        table = stream.read_table()
    validate_table(plan, table)
    rows = table.to_pylist()
    assert [item["fld_index_minute_dt"] for item in rows] == [
        datetime(2024, 1, 2, 9, 31),
        datetime(2024, 1, 2, 9, 32),
        datetime(2024, 1, 2, 9, 33),
    ]


def test_committed_minute_snapshot_keeps_time_contract_and_is_readable(tmp_path) -> None:
    catalog, binding, attestation = _catalog_inputs()
    query = replace(
        _minute_query(as_of="2024-01-02T09:35:00+08:00"),
        field_ids=("fld_index_minute_dt", "fld_index_minute_code"),
        filters=(
            FilterPredicate(
                "fld_index_minute_close",
                FilterOperator.RANGE,
                (11.0, 12.0),
            ),
        ),
    )
    plan = admit_query(
        query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )
    db = _write_sources(tmp_path)
    source = SourceRevision(
        "minute",
        "duckdb",
        (SourceFileEvidence("minute.duckdb", db.stat().st_size, 20),),
        "schema",
        "2024-01-02T09:35:00+08:00",
        "metadata",
    )
    provider = DuckDBColumnarProvider(db)
    with provider.open_stream(
        plan,
        execution_budget=_execution_budget(),
        execution_estimate=_execution_estimate(plan, _execution_budget()),
        scratch_root=tmp_path / "scratch",
    ) as stream:
        logical = build_logical_snapshot(
            plan,
            source_revisions=(source,),
            output_schema=stream.schema,
            provider_version="duckdb-minute-v2",
            compiler_version="sql-minute-v2",
        )
        snapshot = publish_parquet_snapshot(
            batches=stream,
            schema=stream.schema,
            plan=plan,
            logical_snapshot=logical,
            root=tmp_path / "snapshots",
        )
    manifest = verify_parquet_snapshot(snapshot)
    assert manifest["event_min"] == "2024-01-02T09:32:00.000000+08:00"
    assert manifest["event_max"] == "2024-01-02T09:33:00.000000+08:00"
    assert manifest["minute_time_contract"] == {
        "timezone": "Asia/Shanghai",
        "timestamp_storage": "naive_local_wall_clock",
        "timestamp_role": "completed_bar_end",
        "bar_interval": "1m",
        "availability_rule": "event-time-is-completed-bar-available-time-v1",
        "normalization_version": "minute-time-normalization-v1",
    }
    reference = build_dataset_artifact_ref(snapshot, allowed_root=tmp_path / "snapshots")
    dataset = ArtifactResolver(tmp_path / "snapshots").resolve(reference)
    assert len(pa.Table.from_batches(list(dataset.iter_batches(columns=plan.query.field_ids)))) == 2


def test_incomplete_bar_is_not_visible_as_of(tmp_path) -> None:
    plan = _minute_plan(as_of="2024-01-02T09:32:00+08:00")
    db = _write_sources(tmp_path)
    with DuckDBColumnarProvider(db).open_stream(
        plan,
        execution_budget=_execution_budget(),
        execution_estimate=_execution_estimate(plan, _execution_budget()),
        scratch_root=tmp_path / "scratch",
    ) as stream:
        rows = stream.read_table().to_pylist()
    assert [item["fld_index_minute_close"] for item in rows] == [10.0, 11.0]

    one_microsecond_early = _minute_plan(
        as_of="2024-01-02T09:31:59.999999+08:00"
    )
    with DuckDBColumnarProvider(db).open_stream(
        one_microsecond_early,
        execution_budget=_execution_budget(),
        execution_estimate=_execution_estimate(
            one_microsecond_early,
            _execution_budget(),
        ),
        scratch_root=tmp_path / "scratch",
    ) as stream:
        assert [
            item["fld_index_minute_close"] for item in stream.read_table().to_pylist()
        ] == [10.0]


def test_cross_day_lunch_and_night_rows_are_not_date_truncated(tmp_path) -> None:
    plan = _minute_plan(
        start_at="2024-01-02T11:30:00+08:00",
        end_at="2024-01-03T00:02:00+08:00",
        as_of="2024-01-03T00:01:00+08:00",
    )
    db = _write_sources(tmp_path)
    with DuckDBColumnarProvider(db).open_stream(
        plan,
        execution_budget=_execution_budget(),
        execution_estimate=_execution_estimate(plan, _execution_budget()),
        scratch_root=tmp_path / "scratch",
    ) as stream:
        output = stream.read_table().to_pylist()
    assert [item["fld_index_minute_close"] for item in output] == [
        14.0,
        15.0,
        16.0,
        17.0,
    ]


def test_time_contract_identity_and_legacy_codec_compatibility() -> None:
    first = _minute_plan()
    shifted_range = _minute_plan(start_at="2024-01-02T09:32:00+08:00")
    shifted_as_of = _minute_plan(as_of="2024-01-02T09:33:00+08:00")
    assert len({first.plan_hash, shifted_range.plan_hash, shifted_as_of.plan_hash}) == 3
    assert admitted_plan_from_dict(first.to_dict()).plan_hash == first.plan_hash

    source = SourceRevision(
        "minute",
        "duckdb",
        (SourceFileEvidence("minute.duckdb", 10, 20),),
        "schema",
        "2024-01-02T09:35:00+08:00",
        "metadata",
    )
    snapshots = {
        build_logical_snapshot(
            plan,
            source_revisions=(source,),
            output_schema="timestamp[us],string,double",
            provider_version="provider-v1",
            compiler_version="sql-v2",
        ).logical_snapshot_id
        for plan in (first, shifted_range, shifted_as_of)
    }
    assert len(snapshots) == 3
    node = OperatorNodeRecipe(
        "panel", "research.panel", "1.0.0", (), {"request_ids": ["minute"]}, (),
    )
    runtime_hashes = {
        _node_configuration_hash(
            SimpleNamespace(
                request_ids=("minute",),
                queries=(plan.query,),
                root_seed=7,
                fixed_clock="2024-01-02T09:35:00+08:00",
            ),
            node,
        )
        for plan in (first, shifted_range, shifted_as_of)
    }
    assert len(runtime_hashes) == 3
    catalog = load_synthetic_compiled_catalog()
    binding = catalog.bindings["cn_equity.daily_bar.local.v1"]
    policy = PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    attestation = DriftAttestation(
        catalog.catalog_hash,
        binding["binding_id"],
        binding["source_profile"],
        binding["environment"],
        binding["expected_schema_revision"],
        binding["expected_schema_revision"],
        policy.content_hash,
        True,
    )
    legacy_query = QueryIR(
        "cn_equity.daily_bar",
        3,
        ("fld_equity_daily_date", "fld_equity_daily_code"),
        QueryPurpose.AUDIT,
        DateRangeV1(date(2024, 1, 2), date(2024, 1, 5)),
        UniverseSelection(("000001.XSHE",)),
        (),
        (SortKey("fld_equity_daily_date"), SortKey("fld_equity_daily_code")),
        QueryBudget(100, 1_000_000),
        adjustment="unadjusted",
        as_of="2024-01-05",
    )
    legacy = admit_query(
        legacy_query,
        catalog=catalog,
        binding=binding,
        attestation=attestation,
    )
    assert isinstance(legacy.query.time_range, DateRangeV1)
    assert legacy.query.time_range.to_dict() == {"start": "2024-01-02", "end": "2024-01-05"}
    assert typed_canonical_hash(legacy.query.to_dict()) == (
        "3a80d007d24be0fc45a8ccb7d846efef171c67026676c22fc464029d45c496a1"
    )
    assert admitted_plan_from_dict(legacy.to_dict()).plan_hash == legacy.plan_hash


def test_retired_minute_visibility_fields_are_not_accepted_by_codec() -> None:
    payload = _minute_plan().to_dict()
    payload["minute_source_visibility_hash"] = "a" * 64

    with pytest.raises(QueryIRInvalidError, match="旧分钟来源可见性 QueryPlan 不受支持"):
        admitted_plan_from_dict(payload)


def test_package_time_contract_version_is_explicit() -> None:
    request = {
        "request_id": "index-minute",
        "dataset_id": "cn_index.minute_bar",
        "dataset_version": 2,
        "field_ids": ["fld_index_minute_dt", "fld_index_minute_code"],
        "purpose": "audit",
        "time_range": {
            "contract_version": "instant-range-v2",
            "start_at": "2024-01-02T09:31:00+08:00",
            "end_at": "2024-01-03T02:31:00+08:00",
            "timezone": "Asia/Shanghai",
        },
        "universe": {"instruments": [CODE], "snapshot_id": None},
        "filters": [],
        "sort": [
            {"field_id": "fld_index_minute_dt", "descending": False},
            {"field_id": "fld_index_minute_code", "descending": False},
        ],
        "budget": {"max_rows": 100, "max_bytes": 1_000_000, "batch_size": 10},
        "adjustment": "raw",
        "limit": None,
    }
    compiled = compile_query_requests(
        [request], as_of="2024-01-03T02:30:00+08:00"
    )
    assert isinstance(compiled.queries[0].time_range, InstantRangeV2)
    assert compiled.queries[0].ir_version == QUERY_IR_V2_VERSION

    untagged = dict(request)
    untagged["time_range"] = {
        "start_at": "2024-01-02T09:31:00+08:00",
        "end_at": "2024-01-02T09:32:00+08:00",
        "timezone": "Asia/Shanghai",
    }
    with pytest.raises(ResearchPackageError, match="schema 不匹配"):
        compile_query_requests([untagged], as_of="2024-01-03T02:30:00+08:00")


def test_mixed_frequency_package_normalizes_daily_as_of_only() -> None:
    minute = {
        "request_id": "index-minute",
        "dataset_id": "cn_index.minute_bar",
        "dataset_version": 2,
        "field_ids": ["fld_index_minute_dt", "fld_index_minute_code"],
        "purpose": "audit",
        "time_range": {
            "contract_version": "instant-range-v2",
            "start_at": "2024-01-02T09:31:00+08:00",
            "end_at": "2024-01-03T02:31:00+08:00",
            "timezone": "Asia/Shanghai",
        },
        "universe": {"instruments": [CODE], "snapshot_id": None},
        "filters": [],
        "sort": [
            {"field_id": "fld_index_minute_dt", "descending": False},
            {"field_id": "fld_index_minute_code", "descending": False},
        ],
        "budget": {"max_rows": 100, "max_bytes": 1_000_000, "batch_size": 10},
        "adjustment": "raw",
        "limit": None,
    }
    daily = {
        **minute,
        "request_id": "index-daily",
        "dataset_id": "cn_index.daily_bar",
        "dataset_version": 1,
        "field_ids": ["fld_index_daily_date", "fld_index_daily_code"],
        "time_range": {"start": "2024-01-02", "end": "2024-01-03"},
        "adjustment": "unadjusted",
        "sort": [
            {"field_id": "fld_index_daily_date", "descending": False},
            {"field_id": "fld_index_daily_code", "descending": False},
        ],
    }

    compiled = compile_query_requests(
        [minute, daily],
        as_of="2024-01-03T02:30:00+08:00",
    )

    assert compiled.queries[0].as_of == "2024-01-03T02:30:00.000000+08:00"
    assert compiled.queries[1].as_of == "2024-01-03"


def test_minute_and_daily_contracts_cannot_be_cross_admitted() -> None:
    catalog, binding, attestation = _catalog_inputs()
    daily_shaped = QueryIR(
        "cn_index.minute_bar",
        2,
        ("fld_index_minute_dt", "fld_index_minute_code"),
        QueryPurpose.AUDIT,
        DateRangeV1(date(2024, 1, 2), date(2024, 1, 3)),
        UniverseSelection((CODE,)),
        (),
        (SortKey("fld_index_minute_dt"), SortKey("fld_index_minute_code")),
        QueryBudget(100, 1_000_000),
        adjustment="raw",
        as_of="2024-01-03",
    )
    with pytest.raises(QueryIRInvalidError, match="InstantRangeV2"):
        admit_query(
            daily_shaped,
            catalog=catalog,
            binding=binding,
            attestation=attestation,
        )

    with pytest.raises(QueryIRInvalidError, match="带偏移"):
        replace(_minute_query(), as_of="2024-01-02T09:32:00")

    wrong_market_timezone = replace(
        _minute_query(),
        time_range=InstantRangeV2(
            _instant("2024-01-02T09:31:00-05:00"),
            _instant("2024-01-02T09:35:00-05:00"),
            timezone="America/New_York",
        ),
        as_of="2024-01-02T09:32:00-05:00",
    )
    with pytest.raises(QueryIRInvalidError, match="Catalog dataset 语义"):
        admit_query(
            wrong_market_timezone,
            catalog=catalog,
            binding=binding,
            attestation=attestation,
        )


def test_minute_admission_rejects_uncompiled_availability_policy() -> None:
    catalog, binding, attestation = _catalog_inputs()
    policies = {key: value for key, value in catalog.policies.items()}
    policy_id = "available.minute.completed_bar.v1"
    changed_policy = dict(policies[policy_id])
    changed_rules = dict(changed_policy["rules"])
    changed_rules["market_visible_after"] = "unknown"
    changed_policy["rules"] = changed_rules
    policies[policy_id] = MappingProxyType(changed_policy)
    forged_catalog = replace(catalog, policies=MappingProxyType(policies))
    with pytest.raises(QueryCatalogUnapprovedError, match="不能编译"):
        admit_query(
            _minute_query(),
            catalog=forged_catalog,
            binding=binding,
            attestation=attestation,
        )
