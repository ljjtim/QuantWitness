"""正式 Result 的报告筛选下推、完整验证和留出隔离；不访问数据库。"""
from __future__ import annotations

from dataclasses import replace
from datetime import date
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.data_plane import DatasetFilter
from research_pipeline.evidence.qlib_report import read_prediction_frame
from research_pipeline.platform import canonical_json
from research_pipeline.results import (
    ResultAssembler, ResultContractError, ResultSpec, ResultStore, ResultTableSpec, load_result_context,
)
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from test_qlib_report import _request, _table
from test_result_bundle import HASH_A, HASH_B, HASH_C, HASH_D, _data_reference, _proof, _runtime_fixture, _spec


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    import duckdb

    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: pytest.fail("报告用例禁止访问数据库"))


def sealed_predictions(root, table, *, row_group_size=20, write_statistics=True):
    """将预测与独立留出表经正式 Assembler 封存，供读取验收使用。"""
    run_root, result_root, _ = _runtime_fixture(root)
    external = ExternalArtifactStore(run_root / "external-artifacts")
    staging = external.prepare()
    (staging / "predictions").mkdir()
    (staging / "holdout").mkdir()
    middle = table.num_rows // 2
    for index, part in enumerate((table.slice(0, middle), table.slice(middle))):
        pq.write_table(part, staging / f"predictions/part-{index}.parquet",
            row_group_size=row_group_size, write_statistics=write_statistics)
    pq.write_table(pa.table({"target": [999.0]}), staging / "holdout/part-0.parquet")
    commit = external.commit(staging, artifact_name="predictions", artifact_type="research.model-validation-predictions.v2")
    record_path = run_root / "operator-dag-run.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["outputs"]["statistics"]["predictions"] = commit.artifact_ref.to_dict()
    record_path.write_text(canonical_json(record), encoding="utf-8")
    result_spec = ResultSpec.build((*_spec().tables,
        ResultTableSpec("predictions", "diagnostic", "statistics", "predictions",
            "research.model-validation-predictions.v2", "research.model-predictions.v2", "predictions"),
        ResultTableSpec("holdout", "diagnostic", "statistics", "predictions",
            "research.model-validation-predictions.v2", "fixture.holdout.v1", "holdout"),
    ))
    bundle, directory, _ = ResultAssembler(result_root).finalize(
        run_root=run_root, project_id="research_package_test", package_hash=HASH_B, plan_hash=HASH_C,
        result_spec=result_spec, catalog_hashes={"prices": HASH_D}, data_references={"prices": _data_reference()},
        metric_proofs=(_proof(),), implementation_manifest_hash=HASH_A, claim_level="research_observation",
        formal_input_request_ids=("prices",), input_claim_ceilings={"prices": "research_observation"},
    )
    request = _request()
    request["result_id"] = bundle.result_id
    return result_root, directory, bundle, request


@pytest.mark.parametrize("write_statistics", [True, False])
def test_formal_report_filters_before_materialization_and_preserves_labels(tmp_path, monkeypatch, write_statistics):
    table = _table()
    others = table.set_column(table.schema.get_field_index("candidate_id"), "candidate_id", pa.repeat("other", table.num_rows))
    table = pa.concat_tables([others, table])
    table = table.append_column("unused_payload", pa.repeat("不应物化" * 1000, table.num_rows))
    result_root, directory, _, request = sealed_predictions(tmp_path, table, write_statistics=write_statistics)
    request["window"] = {"start": "2020-01-02", "end": "2020-01-03"}
    context = load_result_context(directory, result_store=result_root, additional_table_ids=("predictions",))
    from research_pipeline.results import ResultSnapshot
    original = ResultSnapshot.iter_table_batches
    observed = []

    def observe(self, schema_id, **kwargs):
        for batch in original(self, schema_id, **kwargs):
            if schema_id == "research.model-predictions.v2":
                observed.append((batch.num_rows, batch.schema.names, kwargs["filters"]))
            yield batch

    monkeypatch.setattr(ResultSnapshot, "iter_table_batches", observe)
    frame = read_prediction_frame(context, request)
    expected = _table().to_pandas()
    expected = expected.loc[expected.observation_session.between(date(2020, 1, 2), date(2020, 1, 3))]
    expected = expected.rename(columns={"entity_id": "instrument", "observation_session": "datetime",
        "prediction": "score", "actual": "label"})
    expected["datetime"] = pd.to_datetime(expected["datetime"])
    expected = expected.set_index(["instrument", "datetime"])[["score", "label"]].sort_index()
    pd.testing.assert_frame_equal(frame, expected)
    assert sum(rows for rows, _, _ in observed) == 20
    assert all("unused_payload" not in columns and len(filters) == 6 for _, columns, filters in observed)


def test_formal_snapshot_filter_keeps_file_row_order_and_allows_nonprojected_keys(tmp_path):
    result_root, directory, _, _ = sealed_predictions(tmp_path, _table())
    snapshot = ResultStore(result_root, create=False).open_snapshot(directory,
        verify_schema_ids=("research.model-predictions.v2",))
    batches = list(snapshot.iter_table_batches("research.model-predictions.v2", columns=("entity_id",),
        batch_size=7, filters=(DatasetFilter("observation_session", "ge", date(2020, 1, 5)),)))
    assert all(batch.num_rows <= 7 and batch.schema.names == ["entity_id"] for batch in batches)
    assert [value for batch in batches for value in batch.column(0).to_pylist()] == [f"S{i}" for _ in range(6) for i in range(10)]
    unverified = replace(snapshot, verified_schema_ids=frozenset())
    with pytest.raises(ResultContractError, match="未进入本次已验证快照"):
        list(unverified.iter_table_batches("research.model-predictions.v2", filters=(DatasetFilter("stage", "eq", "test"),)))


def test_formal_report_null_selection_values_are_excluded(tmp_path):
    rows = _table().slice(0, 5).to_pylist()
    invalid = []
    for field in ("candidate_id", "stage", "fold_id", "horizon_sessions", "observation_session"):
        invalid.append({**rows[0], field: None})
    table = pa.Table.from_pylist([*rows, *invalid], schema=_table().schema)
    result_root, directory, _, request = sealed_predictions(tmp_path, table)
    context = load_result_context(directory, result_store=result_root, additional_table_ids=("predictions",))
    assert len(read_prediction_frame(context, request)) == 5


@pytest.mark.parametrize("storage", ["memory", "parquet"])
@pytest.mark.parametrize("empty", [False, True])
def test_snapshot_batch_contract_for_empty_results_and_optional_filters(tmp_path, storage, empty):
    from test_qlib_report import _context

    table = _table()
    if empty:
        table = table.slice(0, 0)
    if storage == "memory":
        snapshot, schema_id = _context(table).snapshot, "prediction.v2"
    else:
        result_root, directory, _, _ = sealed_predictions(tmp_path, table)
        snapshot = load_result_context(directory, result_store=result_root,
            additional_table_ids=("predictions",)).snapshot
        schema_id = "research.model-predictions.v2"
    for batch_size in (1, 7):
        for filters in ((), (DatasetFilter("candidate_id", "eq", "ridge"),),
                        (DatasetFilter("candidate_id", "eq", "absent"),)):
            batches = list(snapshot.iter_table_batches(schema_id, columns=("entity_id",),
                batch_size=batch_size, filters=filters))
            assert all(batch.num_rows <= batch_size and batch.schema.names == ["entity_id"] for batch in batches)
            actual = [value for batch in batches for value in batch.column(0).to_pylist()]
            expected = [] if filters and filters[0].value == "absent" else table["entity_id"].to_pylist()
            assert actual == expected
        implicit = list(snapshot.iter_table_batches(schema_id, batch_size=batch_size))
        explicit = list(snapshot.iter_table_batches(schema_id, batch_size=batch_size, filters=()))
        assert all(batch.schema.names == table.schema.names for batch in implicit)
        assert pa.Table.from_batches(implicit, schema=table.schema).equals(
            pa.Table.from_batches(explicit, schema=table.schema))
    for filters in ((), (DatasetFilter("candidate_id", "eq", "ridge"),)):
        for batch_size in (0, -1):
            with pytest.raises((ValueError, ResultContractError)):
                list(snapshot.iter_table_batches(schema_id, batch_size=batch_size, filters=filters))


def test_formal_report_keeps_wildcard_duplicate_and_budget_rejections(tmp_path):
    rows = _table().to_pylist()
    for row in rows:
        row.update(stage="test", fold_id="fold-1" if row["observation_session"].day <= 5 else "fold-2")
    result_root, directory, _, request = sealed_predictions(tmp_path, pa.Table.from_pylist(rows))
    request["selection"].update(stage="test", fold_id="*")
    context = load_result_context(directory, result_store=result_root, additional_table_ids=("predictions",))
    assert len(read_prediction_frame(context, request)) == 100
    request["budget"]["max_rows"] = 99
    with pytest.raises(ValueError, match="max_rows"):
        read_prediction_frame(context, request)
    request["budget"].update(max_rows=1000, memory_bytes=20)
    with pytest.raises(ValueError, match="memory_bytes"):
        read_prediction_frame(context, request)
    request["budget"]["memory_bytes"] = 64 * 1024 * 1024
    request["selection"]["candidate_id"] = "absent"
    with pytest.raises(ValueError, match="没有预测样本"):
        read_prediction_frame(context, request)
    overlap = dict(rows[0], fold_id="fold-2")
    result_root, directory, _, request = sealed_predictions(tmp_path / "duplicate", pa.Table.from_pylist([*rows, overlap]))
    request["selection"].update(stage="test", fold_id="*")
    context = load_result_context(directory, result_store=result_root, additional_table_ids=("predictions",))
    with pytest.raises(ValueError, match="重叠来源"):
        read_prediction_frame(context, request)


def test_pushdown_keeps_full_requested_file_verification_and_holdout_unopened(tmp_path, monkeypatch):
    table = _table()
    others = table.set_column(table.schema.get_field_index("candidate_id"), "candidate_id", pa.repeat("other", table.num_rows))
    result_root, directory, bundle, request = sealed_predictions(tmp_path, pa.concat_tables([table, others]))
    holdout = directory / next(iter(next(item for item in bundle.tables if item.table_id == "holdout").files))
    original_open = Path.open

    def forbid_holdout(path, *args, **kwargs):
        if path == holdout:
            pytest.fail("报告不得打开未请求的holdout表")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", forbid_holdout)
    context = load_result_context(directory, result_store=result_root, additional_table_ids=("predictions",))
    assert len(read_prediction_frame(context, request)) == 100
    manifest = next(item for item in bundle.tables if item.table_id == "predictions")
    excluded = directory / list(manifest.files)[1]
    # 替换测试副本的目录项，避免改写只读硬链接指向的上游。
    from research_pipeline.platform.immutable_files import unlink_readonly_file
    replacement = tmp_path / "changed.parquet"
    replacement.write_bytes(excluded.read_bytes())
    unlink_readonly_file(excluded)
    replacement.replace(excluded)
    with excluded.open("ab") as handle:
        handle.write(b"changed")
    with pytest.raises(ResultContractError, match="摘要|hash"):
        load_result_context(directory, result_store=result_root, additional_table_ids=("predictions",))
