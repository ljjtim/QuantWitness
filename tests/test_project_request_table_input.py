from __future__ import annotations

from pathlib import Path
from datetime import date, datetime
import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.runtime.contracts import ArtifactRef
from research_pipeline.runtime.project_table_input import (
    ProjectRequestAdmissionInput,
    ProjectRequestTableInput,
)
from research_pipeline.runtime import project_node_runner
from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
from research_pipeline.runtime.errors import RuntimeIntegrityError


def _write_table(path: Path, table: pa.Table) -> dict[str, object]:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return {
        "relative_path": path.relative_to(path.parents[2]).as_posix(),
        "byte_size": path.stat().st_size,
    }


def _request_input(
    root: Path,
    requests: dict[str, tuple[dict[str, object], ...]],
) -> ProjectRequestTableInput:
    return ProjectRequestTableInput(
        port="data",
        artifact_type="data.columnar-bundle.v1",
        source_identity="bundle",
        source_root=root,
        requests={
            request_id: {
                "source_identity": request_id,
                "schema_hash": "0" * 64,
                "files": files,
            }
            for request_id, files in requests.items()
        },
    )


def test_request_tables_allow_heterogeneous_schemas_between_requests(
    tmp_path: Path,
) -> None:
    root = tmp_path / "artifact"
    daily = _write_table(
        root / "data" / "daily" / "part.parquet",
        pa.table({"date": ["2024-01-31"], "close": [10.0]}),
    )
    master = _write_table(
        root / "data" / "master" / "part.parquet",
        pa.table({"code": ["000001.XSHE"], "start_date": ["1991-04-03"]}),
    )
    inputs = _request_input(root, {"daily": (daily,), "master": (master,)})

    daily_rows = [
        row
        for batch in inputs.request("daily").iter_batches(
            columns=("date", "close"), batch_size=16
        )
        for row in batch.to_pylist()
    ]
    master_rows = [
        row
        for batch in inputs.request("master").iter_batches(
            columns=("code", "start_date"), batch_size=16
        )
        for row in batch.to_pylist()
    ]

    assert daily_rows == [{"date": "2024-01-31", "close": 10.0}]
    assert master_rows == [{"code": "000001.XSHE", "start_date": "1991-04-03"}]
    inputs.assert_complete()


def test_request_table_rejects_schema_drift_within_one_request(
    tmp_path: Path,
) -> None:
    root = tmp_path / "artifact"
    first = _write_table(
        root / "data" / "daily" / "part-0.parquet",
        pa.table({"date": ["2024-01-31"], "close": [10.0]}),
    )
    second = _write_table(
        root / "data" / "daily" / "part-1.parquet",
        pa.table({"date": ["2024-02-29"], "price": [11.0]}),
    )
    inputs = _request_input(root, {"daily": (first, second)})

    with pytest.raises(ValueError, match="project_table_input_schema_mismatch"):
        inputs.request("daily")


def test_request_table_rejects_unknown_request(tmp_path: Path) -> None:
    root = tmp_path / "artifact"
    daily = _write_table(
        root / "data" / "daily" / "part.parquet",
        pa.table({"date": ["2024-01-31"]}),
    )
    inputs = _request_input(root, {"daily": (daily,)})

    with pytest.raises(ValueError, match="project_request_table_unknown_request"):
        inputs.request("undeclared")


def test_requested_table_must_be_fully_consumed(tmp_path: Path) -> None:
    root = tmp_path / "artifact"
    daily = _write_table(
        root / "data" / "daily" / "part.parquet",
        pa.table({"date": ["2024-01-31"]}),
    )
    inputs = _request_input(root, {"daily": (daily,)})
    inputs.request("daily")

    with pytest.raises(ValueError, match="project_table_input_not_fully_consumed"):
        inputs.assert_complete()


def test_every_authorized_request_must_be_opened_and_consumed(
    tmp_path: Path,
) -> None:
    root = tmp_path / "artifact"
    daily = _write_table(
        root / "data" / "daily" / "part.parquet",
        pa.table({"date": ["2024-01-31"]}),
    )
    master = _write_table(
        root / "data" / "master" / "part.parquet",
        pa.table({"code": ["000001.XSHE"]}),
    )
    inputs = _request_input(root, {"daily": (daily,), "master": (master,)})

    tuple(inputs.request("daily").iter_batches(columns=("date",), batch_size=16))

    with pytest.raises(ValueError, match="project_request_table_not_all_requested"):
        inputs.assert_complete()


def test_admission_only_request_has_explicit_metadata_trace(tmp_path: Path) -> None:
    root = tmp_path / "artifact"
    daily = _write_table(
        root / "data" / "daily" / "part.parquet",
        pa.table({"date": ["2024-01-31"]}),
    )
    descriptor = {
        "source_identity": "c" * 64,
        "schema_hash": "d" * 64,
        "files": (daily,),
        "admission": {"field_ids": ["date"]},
    }
    inputs = ProjectRequestTableInput(
        port="data",
        artifact_type="data.columnar-bundle.v1",
        source_identity="bundle",
        source_root=root,
        requests={"daily": descriptor},
    )

    assert inputs.admission("daily")["field_ids"] == ["date"]
    inputs.assert_complete()
    assert inputs.consumption_trace()["daily"] == {
        "source_identity": "c" * 64,
        "schema_hash": "d" * 64,
        "metadata_only": True,
    }

    bound = SimpleNamespace(
        artifact=SimpleNamespace(name="data"),
        request_tables={"daily": descriptor},
        source_root=root,
    )
    ProjectNodeRunner._verify_project_request_consumption(
        (bound,),
        {"data": inputs.consumption_trace()},
        {"daily_request_id": "daily"},
    )


def test_opened_request_cannot_fall_back_to_admission_only(tmp_path: Path) -> None:
    root = tmp_path / "artifact"
    daily = _write_table(
        root / "data" / "daily" / "part.parquet",
        pa.table({"date": ["2024-01-31"]}),
    )
    inputs = ProjectRequestTableInput(
        port="data",
        artifact_type="data.columnar-bundle.v1",
        source_identity="bundle",
        source_root=root,
        requests={
            "daily": {
                "source_identity": "c" * 64,
                "schema_hash": "d" * 64,
                "files": (daily,),
                "admission": {"field_ids": ["date"]},
            }
        },
    )
    inputs.admission("daily")
    inputs.request("daily")

    with pytest.raises(ValueError, match="project_table_input_not_fully_consumed"):
        inputs.assert_complete()


def test_admission_facts_and_consumption_remain_bound_to_verified_request(tmp_path):
    root = tmp_path / "artifact"
    file = _write_table(
        root / "data" / "style" / "part.parquet",
        pa.table({"fld_factor_style_date": ["2024-01-31"]}),
    )
    plan = SimpleNamespace(
        plan_hash="a" * 64,
        query=SimpleNamespace(
            dataset_id="factor.style.daily", dataset_version=1,
            field_ids=("fld_factor_style_date",),
            time_range=SimpleNamespace(start=date(2024, 1, 1), end=date(2024, 1, 31)),
            universe=SimpleNamespace(instruments=(), snapshot_id="market-snapshot"),
            as_of="2024-02-01T09:30:00+08:00",
        ),
        object_name="style_factor_daily", source_profile="factor",
        input_claim_ceiling="research_observation",
        availability_policy_hash="b" * 64,
        daily_availability_policy_ref="available.daily.v1",
        daily_availability_rule="next_session_open",
        factor_publication=SimpleNamespace(publication_id="official-publication"),
    )
    descriptor = {
        "source_identity": "c" * 64, "schema_hash": "d" * 64,
        "source_revision_hash": "e" * 64, "physical_snapshot_id": "f" * 64,
        "files": (file,),
    }
    facts = ProjectNodeRunner._project_request_admission(
        plan,
        descriptor,
        fixed_clock="2024-02-02T09:30:00+08:00",
    )
    input_tables = ProjectRequestTableInput(
        port="data", artifact_type="data.columnar-bundle.v1",
        source_identity="bundle", source_root=root,
        requests={"style": {**descriptor, "admission": facts}},
    )
    assert input_tables.admission("style")["publication_id"] == "official-publication"
    assert input_tables.admission("style")["daily_availability_rule"] == "next_session_open"
    assert input_tables.admission("style")["as_of_cutoff"] == "2024-02-01T09:30:00+08:00"
    with pytest.raises(ValueError, match="unknown_request"):
        input_tables.admission("unknown")
    bound = SimpleNamespace(
        artifact=SimpleNamespace(name="data"), request_tables={"style": {**descriptor, "admission": facts}},
        source_root=root,
    )
    trace = {"data": {"style": {
        "source_identity": "c" * 64, "schema_hash": "d" * 64,
        "columns": ["fld_factor_style_date"], "row_count": 1,
    }}}
    ProjectNodeRunner._verify_project_request_consumption(
        (bound,), trace, {"style_request_id": "style"},
    )
    trace["data"]["style"]["row_count"] = 0
    with pytest.raises(RuntimeIntegrityError, match="未完整消费"):
        ProjectNodeRunner._verify_project_request_consumption(
            (bound,), trace, {"style_request_id": "style"},
        )


def test_request_admission_input_requires_every_bound_request() -> None:
    descriptor = {
        "source_identity": "a" * 64,
        "schema_hash": "b" * 64,
        "admission": {"field_ids": ["dt", "code"]},
    }
    inputs = ProjectRequestAdmissionInput(
        port="minute_admission",
        artifact_type="data.minute-bars.1m.v1",
        source_identity="c" * 64,
        requests={"raw_stock_minute": descriptor},
    )

    assert inputs.admission("raw_stock_minute")["field_ids"] == ["dt", "code"]
    assert inputs.consumption_trace() == {
        "raw_stock_minute": {
            "source_identity": "a" * 64,
            "schema_hash": "b" * 64,
            "metadata_only": True,
        }
    }
    with pytest.raises(ValueError, match="unknown_request"):
        inputs.admission("other")


def test_minute_admission_projection_binds_actual_artifact_and_plan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_id = "raw_stock_minute"
    plan_hash = "1" * 64
    source_revision_hash = "2" * 64
    snapshot_hash = "3" * 64
    plan = SimpleNamespace(
        plan_hash=plan_hash,
        query=SimpleNamespace(
            dataset_id="cn_equity.minute_bar",
            dataset_version=4,
            field_ids=("dt", "code", "volume"),
            time_range=SimpleNamespace(
                start=datetime.fromisoformat("2012-12-01T00:00:00+08:00"),
                end=datetime.fromisoformat("2013-06-01T00:00:00+08:00"),
            ),
            universe=SimpleNamespace(instruments=(), snapshot_id="minute-snapshot"),
            as_of="2013-06-03T09:30:00+08:00",
        ),
        object_name="min1_stock",
        source_profile="source",
        input_claim_ceiling="tradable_simulation",
        availability_policy_hash="4" * 64,
        daily_availability_policy_ref=None,
        daily_availability_rule=None,
        factor_publication=None,
    )
    monkeypatch.setattr(
        project_node_runner,
        "PartitionedDatasetRef",
        SimpleNamespace(from_dict=lambda _payload: SimpleNamespace(
            lineage={
                "admitted_plan_hash": plan_hash,
                "source_revision_hash": source_revision_hash,
            }
        )),
    )
    artifact = ArtifactRef(
        "minute_admission",
        "data.minute-bars.1m.v1",
        "5" * 64,
        "6" * 64,
    )
    payload = json.dumps({
        "request_id": request_id,
        "source_snapshot_hash": snapshot_hash,
        "partitioned_dataset": {},
    }).encode("utf-8")

    projected = ProjectNodeRunner._minute_request_admissions(
        payload,
        artifact=artifact,
        schema_hash="7" * 64,
        admitted_plans={request_id: plan},
        declared_request_ids=frozenset({request_id}),
        fixed_clock="2013-06-03T09:30:00+08:00",
    )

    assert projected[request_id]["source_identity"] == artifact.artifact_key
    admission = projected[request_id]["admission"]
    assert admission["plan_hash"] == plan_hash
    assert admission["source_revision_hash"] == source_revision_hash
    assert admission["physical_snapshot_id"] == snapshot_hash
    assert admission["input_claim_ceiling"] == "tradable_simulation"
    assert admission["as_of_cutoff"] == "2013-06-03T09:30:00+08:00"

    bound = SimpleNamespace(
        artifact=SimpleNamespace(name="minute_admission"),
        request_tables={},
        request_admissions=projected,
        source_root=None,
    )
    trace = {
        "minute_admission": {
            request_id: {
                "source_identity": artifact.artifact_key,
                "schema_hash": "7" * 64,
                "metadata_only": True,
            }
        }
    }
    ProjectNodeRunner._verify_project_request_consumption(
        (bound,),
        trace,
        {"minute_request_id": request_id},
    )

    plan.plan_hash = "8" * 64
    with pytest.raises(RuntimeIntegrityError, match="正式准入计划不一致"):
        ProjectNodeRunner._minute_request_admissions(
            payload,
            artifact=artifact,
            schema_hash="7" * 64,
            admitted_plans={request_id: plan},
            declared_request_ids=frozenset({request_id}),
            fixed_clock="2013-06-03T09:30:00+08:00",
        )
