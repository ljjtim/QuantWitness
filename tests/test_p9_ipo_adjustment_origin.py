from __future__ import annotations


from datetime import date, datetime


import json


from types import SimpleNamespace


import pyarrow as pa


import pytest


from research_pipeline.data_plane import DatasetArtifactRef


from research_pipeline.platform import typed_canonical_hash


from research_pipeline.runtime.adapters import minute_adjustment as adapter


from research_pipeline.runtime.operator_families.minute import build_minute_operator_definitions


LISTED_DATE = date(2024, 6, 7)


EVIDENCE = {
    "instrument_id": "300784.XSHE",
    "listed_date": "2024-06-07",
    "available_at": "2024-06-07T00:00:00+08:00",
    "source_reference": "https://www.szse.cn/disclosure/notice/t20240606_607609.html",
}


def _artifact_reference(name: str, marker: str) -> DatasetArtifactRef:
    return DatasetArtifactRef(
        relative_path=name,
        physical_snapshot_id=marker * 64,
        manifest_hash="c" * 64,
        schema_hash="d" * 64,
        source_revision_hash="e" * 64,
        partitions=("part-000.parquet",),
    )


@pytest.fixture
def ipo_runtime(monkeypatch):
    parameters = {
        "factor_request_id": "daily_factor",
        "corporate_action_request_id": "corporate_actions",
        "instrument_id": "300784.XSHE",
        "asset_class": "cn_stock",
        "as_of": "2024-06-07T15:01:00+08:00",
        "applicable_start": "2024-06-07T09:31:00+08:00",
        "applicable_end": "2024-06-07T15:01:00+08:00",
        "availability_policy_ref": "availability.test",
        "initial_listing_evidence": dict(EVIDENCE),
    }
    daily_rows = [{
        "fld_equity_daily_code": "300784.XSHE",
        "fld_equity_daily_date": LISTED_DATE,
        "fld_equity_daily_close": "999999",
        "fld_equity_daily_factor": "777",
    }]
    action_rows = []
    factor_ref = _artifact_reference("factors", "a")
    action_ref = _artifact_reference("actions", "b")
    from test_minute_runtime_adapters import _action_fixture
    plan, action_dataset = _action_fixture(
        "cn_corporate_action.events", "fld_ca_id", _action_row(LISTED_DATE),
        action_rows, ("300784.XSHE",),
    )

    context = SimpleNamespace(
        effective_resource_budget=SimpleNamespace(memory_bytes=1024 * 1024),
    )
    monkeypatch.setattr(adapter, "_parameters", lambda _: parameters)
    monkeypatch.setattr(adapter, "_input_data_bundle", lambda _: {})
    monkeypatch.setattr(
        adapter, "_columnar_request_rows", lambda *_: (tuple(daily_rows), factor_ref)
    )
    monkeypatch.setattr(
        adapter, "_columnar_request_dataset",
        lambda *_: (action_dataset, action_ref, plan),
    )
    monkeypatch.setattr(
        adapter, "_external_result",
        lambda _, payload, *, parquet_rows, completion_metadata: SimpleNamespace(
            payload=payload, table=pa.Table.from_pylist(parquet_rows["snapshot"]),
            completion_metadata=completion_metadata,
        ),
    )
    return SimpleNamespace(
        parameters=parameters,
        daily_rows=daily_rows,
        action_rows=action_rows,
        references={"daily_factor": factor_ref.to_dict(), "corporate_actions": action_ref.to_dict()},
        run=lambda: adapter.execute_data_minute_adjustment_snapshot_v1(context),
    )


@pytest.mark.parametrize("evidence", [None, {}])
def test_first_day_without_evidence_still_rejects(ipo_runtime, evidence):
    ipo_runtime.parameters["initial_listing_evidence"] = evidence
    with pytest.raises(ValueError, match="前一已完成日 factor"):
        ipo_runtime.run()


def test_omitted_evidence_still_rejects(ipo_runtime):
    del ipo_runtime.parameters["initial_listing_evidence"]
    with pytest.raises(ValueError, match="前一已完成日 factor"):
        ipo_runtime.run()


@pytest.mark.parametrize("updates, message", [
    ({"available_at": "2024-06-07T09:30:01+08:00"}, "开盘时刻"),
    ({"available_at": "2024-06-07T10:00:00+08:00"}, "开盘时刻"),
    ({"available_at": "2024-06-08T00:00:00+08:00"}, "开盘时刻"),
    ({"instrument_id": "300785.XSHE"}, "instrument_id"),
    ({"listed_date": "2024-06-06"}, "本地日期"),
    ({"source_reference": "  "}, "四个非空字符串字段"),
    ({"source_reference": None}, "四个非空字符串字段"),
    ({"extra": "不接受未声明字段"}, "四个非空字符串字段"),
])
def test_invalid_listing_evidence_rejects(ipo_runtime, updates, message):
    ipo_runtime.parameters["initial_listing_evidence"].update(updates)
    with pytest.raises(ValueError, match=message):
        ipo_runtime.run()


@pytest.mark.parametrize("field", tuple(EVIDENCE))
def test_incomplete_listing_evidence_rejects(ipo_runtime, field):
    del ipo_runtime.parameters["initial_listing_evidence"][field]
    with pytest.raises(ValueError, match="四个非空字符串字段"):
        ipo_runtime.run()


def test_pre_open_evidence_later_than_applicable_start_rejects(ipo_runtime):
    ipo_runtime.parameters["applicable_start"] = "2024-06-07T08:00:00+08:00"
    ipo_runtime.parameters["initial_listing_evidence"]["available_at"] = "2024-06-07T08:30:00+08:00"
    with pytest.raises(ValueError, match="适用起点"):
        ipo_runtime.run()


@pytest.mark.parametrize("start", ["2024-06-07T09:30:00+08:00", "2024-06-07T09:31:00+08:00"])
def test_opening_evidence_visible_at_start_keeps_unit_origin(ipo_runtime, start):
    ipo_runtime.parameters["applicable_start"] = start
    evidence = ipo_runtime.parameters["initial_listing_evidence"]
    evidence.update(available_at="2024-06-07T09:30:00+08:00",
                    source_reference="daily_price_unadjusted:code=300784.XSHE;date=2024-06-07;open=25;paused=0")
    result = ipo_runtime.run()
    assert result.payload["initial_listing_evidence"] == evidence
    assert result.payload["snapshot"]["initial_factor"] == "1"
    assert result.payload["previous_closes"] == {}


def test_opening_evidence_later_than_start_rejects(ipo_runtime):
    ipo_runtime.parameters["applicable_start"] = "2024-06-07T09:29:00+08:00"
    ipo_runtime.parameters["initial_listing_evidence"]["available_at"] = "2024-06-07T09:30:00+08:00"
    with pytest.raises(ValueError, match="适用起点"):
        ipo_runtime.run()


def test_listing_evidence_is_stock_only(ipo_runtime):
    ipo_runtime.parameters["asset_class"] = "cn_etf"
    with pytest.raises(ValueError, match="只支持 cn_stock"):
        ipo_runtime.run()


@pytest.mark.parametrize("same_day_factor", ["777", None, "NaN"])
def test_first_day_origin_ignores_daily_close_and_factor(ipo_runtime, same_day_factor):
    ipo_runtime.daily_rows[0]["fld_equity_daily_factor"] = same_day_factor
    ipo_runtime.daily_rows[0]["fld_equity_daily_close"] = None
    result = ipo_runtime.run()
    snapshot = result.payload["snapshot"]
    assert snapshot["initial_factor_date"] == "2024-06-07"
    assert snapshot["initial_factor"] == "1"
    assert all(segment["factor"] == "1" for segment in snapshot["factor_segments"])
    assert result.payload["previous_closes"] == {}
    assert result.payload["input_references"] == ipo_runtime.references
    assert result.payload["initial_listing_evidence"] == EVIDENCE
    row = result.table.to_pylist()[0]
    assert json.loads(row["initial_listing_evidence_json"]) == EVIDENCE
    assert json.loads(row["input_references_json"]) == ipo_runtime.references
    assert snapshot["source_revision_hash"] == typed_canonical_hash({
        "input_references": ipo_runtime.references,
        "initial_listing_evidence": EVIDENCE,
    })


def test_listing_evidence_supports_no_completed_daily_rows(ipo_runtime):
    ipo_runtime.daily_rows.clear()
    assert ipo_runtime.run().payload["snapshot"]["initial_factor"] == "1"


def test_listing_evidence_uses_local_date_and_inclusive_start(ipo_runtime):
    ipo_runtime.parameters["applicable_start"] = "2024-06-06T16:00:00+00:00"
    result = ipo_runtime.run()
    assert result.payload["snapshot"]["initial_factor_date"] == "2024-06-07"


def test_listing_source_changes_snapshot_identity(ipo_runtime):
    original = ipo_runtime.run().payload["snapshot"]
    ipo_runtime.parameters["initial_listing_evidence"]["source_reference"] += "#listing"
    changed = ipo_runtime.run().payload["snapshot"]
    assert changed["source_revision_hash"] != original["source_revision_hash"]
    assert changed["factor_snapshot_hash"] != original["factor_snapshot_hash"]


def _add_previous_day(ipo_runtime):
    ipo_runtime.daily_rows.insert(0, {
        "fld_equity_daily_code": "300784.XSHE",
        "fld_equity_daily_date": date(2024, 6, 6),
        "fld_equity_daily_close": "25",
        "fld_equity_daily_factor": "2.75",
    })


@pytest.mark.parametrize("available_at", [EVIDENCE["available_at"], "2024-06-07T09:30:00+08:00"])
def test_prior_factor_and_listing_evidence_conflict(ipo_runtime, available_at):
    ipo_runtime.parameters["initial_listing_evidence"]["available_at"] = available_at
    _add_previous_day(ipo_runtime)
    with pytest.raises(ValueError, match="不能同时声明 IPO"):
        ipo_runtime.run()


@pytest.mark.parametrize("evidence", [None, {}])
def test_historical_origin_keeps_factor_lineage_and_result_schema(ipo_runtime, evidence):
    _add_previous_day(ipo_runtime)
    ipo_runtime.parameters["initial_listing_evidence"] = evidence
    result = ipo_runtime.run()
    snapshot = result.payload["snapshot"]
    assert snapshot["initial_factor_date"] == "2024-06-06"
    assert snapshot["initial_factor"] == "2.75"
    assert snapshot["source_revision_hash"] == typed_canonical_hash(ipo_runtime.references)
    assert "initial_listing_evidence" not in result.payload
    assert "initial_listing_evidence_json" not in result.table.column_names


def _action_row(effective_date, *, status=0):
    return {
        "fld_ca_id": 1,
        "fld_ca_code": "300784.XSHE",
        "fld_ca_implementation_pub_date": date(2024, 6, 5),
        "fld_ca_add_time": datetime(2024, 6, 5, 8),
        "fld_ca_mod_time": datetime(2024, 6, 5, 8),
        "fld_ca_ex_date": effective_date,
        "fld_ca_status": status,
        "fld_ca_note": None,
        "fld_ca_plan_progress": "实施方案",
    }


@pytest.mark.parametrize("effective_date", [date(2024, 6, 6), LISTED_DATE])
def test_ipo_rejects_effective_actions_before_window_filter(ipo_runtime, effective_date):
    ipo_runtime.parameters["applicable_start"] = "2024-06-07T09:32:00+08:00"
    ipo_runtime.action_rows.append(_action_row(effective_date))
    with pytest.raises(ValueError, match="上市前或上市当日生效"):
        ipo_runtime.run()


def test_cancelled_prior_action_does_not_block_origin(ipo_runtime):
    ipo_runtime.action_rows.append(_action_row(date(2024, 6, 6), status=1))
    assert ipo_runtime.run().payload["snapshot"]["initial_factor"] == "1"


def test_operator_declares_optional_listing_json():
    definition = next(
        item for item in build_minute_operator_definitions()
        if item.name == "data.minute.adjustment_snapshot"
    )
    parameter = next(
        item for item in definition.operator_spec.parameters
        if item.name == "initial_listing_evidence"
    )
    assert not parameter.required
    assert parameter.validate(None) is None
    assert parameter.validate({}) == {}
    assert parameter.validate(EVIDENCE) == EVIDENCE
