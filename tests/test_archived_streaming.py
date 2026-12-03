"""归档顺序证明、流式预算与请求恢复边界。"""
from dataclasses import replace
from datetime import date
from types import SimpleNamespace

import pyarrow as pa
import pytest

from research_pipeline.data_plane import build_logical_snapshot, publish_parquet_snapshot
from research_pipeline.data_plane import archived_inputs as archive
from research_pipeline.data_plane.dataset_artifacts import build_dataset_artifact_ref
from research_pipeline.data_plane.errors import QualityGateError, SnapshotIntegrityError
from research_pipeline.data_plane.revision import SourceFileEvidence, SourceRevision
from research_pipeline.runtime.diagnostics import _valid_failure_context
from test_archived_inputs import _case


def _ordered_case(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    table = pa.table({"fld_date": [date(2025, 1, 2), date(2025, 2, 3)],
                      "fld_code": ["000001.XSHE", "600000.XSHG"], "fld_value": [1.0, 2.0]})
    revision = SourceRevision("ordered", "synthetic", (SourceFileEvidence("fixture", 1, 1),),
                              "a" * 64, None, "metadata")
    root = tmp_path / "ordered-input"
    path = publish_parquet_snapshot(batches=table.to_batches(max_chunksize=1), schema=table.schema,
        plan=original, logical_snapshot=build_logical_snapshot(original, source_revisions=(revision,),
            output_schema=table.schema, provider_version="fixture", compiler_version="fixture"), root=root)
    manifest["requests"]["input"].update(root=str(root), reference=build_dataset_artifact_ref(path, allowed_root=root).to_dict())
    return catalog, original, manifest, budget


def test_admission_proves_global_order_and_reuses_resolved_source(tmp_path, monkeypatch):
    catalog, original, manifest, budget = _ordered_case(tmp_path)
    calls = []
    original_resolve = archive._resolve_entry

    def resolve(entry):
        calls.append(entry["root"])
        return original_resolve(entry)

    monkeypatch.setattr(archive, "_resolve_entry", resolve)
    admitted, estimates, _ = archive.admit_archived_queries({"input": original.query}, catalog=catalog,
        execution_budgets={"input": budget}, manifest=manifest)
    assert len(calls) == 1
    estimate = estimates["input"]
    assert not estimate.has_order_by and estimate.sort_working_set_bytes == 0
    result, verified = archive.materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "out")
    assert verified["input"]["row_count"] == 2
    monkeypatch.setattr(archive, "_archive_publish_batches", lambda *a: pytest.fail("恢复不得重读已完成输入"))
    repeated, _ = archive.materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
        execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "out")
    assert repeated == result


def test_cross_file_disorder_keeps_bounded_sort(tmp_path):
    catalog, original, manifest, budget = _case(tmp_path)
    _, estimates, _ = archive.admit_archived_queries({"input": original.query}, catalog=catalog,
        execution_budgets={"input": budget}, manifest=manifest)
    assert estimates["input"].has_order_by and estimates["input"].sort_working_set_bytes > 0


def test_ordered_publish_retains_one_batch_not_entire_input(monkeypatch):
    consumed = []
    batch = pa.record_batch({"key": list(range(32)), "value": [1.0] * 32})

    def source(*args, **kwargs):
        for index in range(30):
            consumed.append(index)
            yield batch

    monkeypatch.setattr("research_pipeline.data_plane.archive_read._snapshot_batches", source)
    plan = SimpleNamespace(query=SimpleNamespace(field_ids=("key", "value")),
                           temporal_selection=SimpleNamespace(requires_consumer_binding=False), primary_key=("key",))
    estimate = SimpleNamespace(provider_batch_rows=32, provider_duckdb_memory_bytes=4096, has_order_by=False)
    stream = archive._archive_publish_batches(None, (), plan, batch.schema, estimate)
    assert next(stream).equals(batch) and consumed == [0]
    assert len(list(stream)) == 29
    estimate.has_order_by = True
    with pytest.raises(SnapshotIntegrityError, match="排序超过"):
        list(archive._archive_publish_batches(None, (), plan, batch.schema, estimate))


def test_order_proof_does_not_bypass_publish_gate_or_failure_diagnostic(tmp_path, monkeypatch):
    catalog, original, manifest, budget = _ordered_case(tmp_path)
    admitted, estimates, _ = archive.admit_archived_queries({"input": original.query}, catalog=catalog,
        execution_budgets={"input": budget}, manifest=manifest)
    original_batches = archive._snapshot_batches

    def changed(*args, **kwargs):
        table = pa.Table.from_batches(list(original_batches(*args, **kwargs)))
        yield from table.take(pa.array(list(reversed(range(table.num_rows))))).to_batches()

    monkeypatch.setattr("research_pipeline.data_plane.archive_read._snapshot_batches", changed)
    with pytest.raises(QualityGateError, match="乱序") as caught:
        archive.materialize_archived_inputs(persist_inputs=True, manifest=manifest, admitted_plans=admitted,
            execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "out")
    detail = caught.value.failure_payload
    assert _valid_failure_context(detail)
    assert detail["request_id"] == "input" and detail["completed_request_ids"] == []
    assert detail["request_status"] == "opened" and detail["provider"] == "archived_parquet"
    assert not list((tmp_path / "out").rglob("COMMITTED"))


def test_partial_failure_diagnostic_retains_completed_requests(tmp_path, monkeypatch):
    catalog, original, manifest, budget = _ordered_case(tmp_path)
    admitted, estimates, _ = archive.admit_archived_queries({"input": original.query}, catalog=catalog,
        execution_budgets={"input": budget}, manifest=manifest)
    manifest["requests"]["later"] = manifest["requests"]["input"]
    admitted["later"] = admitted["input"]
    estimates["later"] = replace(estimates["input"], object_name="wrong")
    with pytest.raises(SnapshotIntegrityError, match="预算证据") as caught:
        archive.materialize_archived_inputs(manifest=manifest, admitted_plans=admitted,
            execution_estimates=estimates, execution_budget=budget, artifact_root=tmp_path / "out")
    assert caught.value.failure_payload["completed_request_ids"] == ["input"]
    assert caught.value.failure_payload["request_id"] == "later"

@pytest.mark.parametrize("ordered", [True, False])
def test_wide_string_order_proof_shrinks_python_projection(tmp_path, ordered):
    import pyarrow.parquet as pq

    keys = list(range(64))
    if not ordered:
        keys[31], keys[32] = keys[32], keys[31]
    table = pa.table({"key": keys, "text": ["x" * 512] * 63 + ["x" * 1536]})
    file = tmp_path / "wide.parquet"
    pq.write_table(table, file)

    class Dataset:
        allowed_columns = ("key", "text")

        def iter_batches(self, *, columns, batch_size):
            with pq.ParquetFile(file) as source:
                yield from source.iter_batches(columns=list(columns), batch_size=batch_size)

    plan = SimpleNamespace(columns=(("key", "key"), ("text", "text")),
        field_types=(("key", "int64"), ("text", "string")), primary_key=("key",),
        temporal_selection=SimpleNamespace(requires_consumer_binding=False), object_name="wide",
        query=SimpleNamespace(budget=SimpleNamespace(batch_size=64), to_dict=lambda: {}))
    budget = SimpleNamespace(memory_bytes=100_000)
    assert 8 * table.nbytes + table.num_rows * 2 * 128 > budget.memory_bytes
    evidence = archive._evidence({"kind": "dataset"}, plan, (file,),
        SimpleNamespace(source_revision_hash="a" * 64), dataset=Dataset(), execution_budget=budget)
    assert evidence.has_order_by is not ordered
    assert dict(evidence.variable_width_upper) == {"text": 1536}
    pq.write_table(pa.table({"key": [0], "text": ["x" * 200_000]}), file)
    with pytest.raises(SnapshotIntegrityError, match="字段宽度检查超过"):
        archive._evidence({"kind": "dataset"}, plan, (file,),
            SimpleNamespace(source_revision_hash="a" * 64), dataset=Dataset(), execution_budget=budget)
