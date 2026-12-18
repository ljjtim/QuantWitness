"""直接来源的因果窗口、身份交接与有界 request 消费。"""
from dataclasses import dataclass, replace
from datetime import date
from types import SimpleNamespace

import pyarrow as pa
import pytest

from research_pipeline.data_plane import ArtifactResolver
from research_pipeline.data_plane.direct_sources import DirectDatasetRef
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.runtime.project_causal_execution import _causal_inputs
from research_pipeline.runtime.project_causal_worker import CausalArchiveReaders, run_causal_entry
from research_pipeline.runtime.project_table_input import ProjectTableInput, ProjectRequestTableInput
from test_project_causal_daily import _daily


@dataclass
class Context:
    parameters: dict


class Provider:
    def __init__(self, temporal=False, future=8.):
        self.future = future
        self.manifest = {"admitted_plan_hash": "plan", "temporal_source": temporal}
        self.plan = SimpleNamespace(plan_hash="plan", factor_publication=None)
        self.schema = pa.schema([("date", pa.date32()), ("value", pa.float64())])
        self.calls = []

    def iter_batches(self, **kwargs):
        self.calls.append(("ordinary", kwargs))
        table = pa.table({"date": [date(2024, 1, day) for day in (4, 5, 8, 9)],
                          "value": [4., 5., self.future, self.future + 1]})
        yield from table.select(kwargs["columns"]).to_batches(max_chunksize=kwargs["batch_size"])

    def iter_batches_at(self, **kwargs):
        self.calls.append(("temporal", kwargs))
        table = pa.table({"date": [date(2024, 1, 5)], "value": [5.]})
        yield from table.select(kwargs["columns"]).to_batches(max_chunksize=kwargs["batch_size"])


def ref():
    return DirectDatasetRef("direct/source.json", "a" * 64, "b" * 64, "c" * 64, "d" * 64)


def table_input(tmp_path):
    path = tmp_path / ref().relative_path
    path.parent.mkdir(parents=True)
    path.write_text("{}", encoding="utf-8")
    return ProjectTableInput(port="bars", artifact_type="data.query.v1", source_identity=ref().source_identity,
                             source_root=tmp_path, files=({"relative_path": ref().relative_path, "byte_size": 2},))


@pytest.mark.parametrize("kind,decision,expected", [
    ("feature", "2024-01-08T09:29:59+08:00", [4.]),
    ("feature", "2024-01-08T09:30:00+08:00", [4., 5.]),
    ("label", "2024-01-08T09:30:00+08:00", [8., 9.]),
])
@pytest.mark.parametrize("future", [8., 1e12])
def test_direct_worker_keeps_daily_visibility_and_label_window(tmp_path, monkeypatch, kind, decision, expected, future):
    provider = Provider(future=future)
    if kind == "label":
        expected = [future, future + 1]
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    plan = parse_causal_plan(_daily(kind, decision))
    received = []

    def entry(context, inputs, output_root):
        assert len(inputs) == 1
        assert not hasattr(inputs[0], "_dataset")
        for batch in inputs[0].iter_batches(columns=("value",), batch_size=2):
            received.extend(batch.column(0).to_pylist())
        return ()

    _, facts = run_causal_entry(entry, Context({}), (table_input(tmp_path),), None, {
        "plan": plan.to_dict(), "inherited_lineage": [],
        "partition_identities": {"bars": {"2024-01": [ref().source_identity]}},
        "source_timezones": {"bars": "Asia/Shanghai"}, "direct_sources": {"bars": ref().to_dict()},
    })
    assert received == expected
    assert facts["lineage"][0]["source_partition_ids"] == [ref().source_identity]
    assert provider.calls[0][1]["columns"] == ("value", "date")
    assert len(provider.calls[0][1]["filters"]) == 2
    assert not list(tmp_path.rglob("*.parquet"))


def test_direct_worker_selects_temporal_versions_at_decision(tmp_path, monkeypatch):
    provider = Provider(temporal=True)
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    plan = parse_causal_plan(_daily())
    received = []

    def entry(context, inputs, output_root):
        received.extend(list(inputs[0].iter_batches()))
        return ()

    run_causal_entry(entry, Context({}), (table_input(tmp_path),), None, {
        "plan": plan.to_dict(), "inherited_lineage": [],
        "partition_identities": {"bars": {"2024-01": [ref().source_identity]}},
        "source_timezones": {"bars": "Asia/Shanghai"}, "direct_sources": {"bars": ref().to_dict()},
    })
    assert len(provider.calls) == 1
    assert provider.calls[0][0] == "temporal"
    assert provider.calls[0][1]["consumer_time"] == plan.work_items[0].decision_time
    assert pa.Table.from_batches(received)["value"].to_pylist() == [5.]


@pytest.mark.parametrize("clock,expected", [("09:29:59", [4.]), ("09:30:00", [4., 5.])])
def test_direct_published_factor_binds_market_date_before_worker(tmp_path, monkeypatch, clock, expected):
    provider = Provider(temporal=True)
    provider.plan.factor_publication = object()
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    original = table_input(tmp_path)
    decision = f"2024-01-08T{clock}+08:00"

    def entry(context, inputs, output_root):
        return pa.Table.from_batches(list(inputs[0].iter_batches()))["value"].to_pylist()

    for future in (8., 1e12):
        def scan(*, plan, consumer_time, columns, **kwargs):
            assert plan is provider.plan and consumer_time == date(2024, 1, 8)
            # 即使读取器多给未来日期，项目也只能收到当时已可见的行。
            table = pa.table({"date": [date(2024, 1, d) for d in (4, 5, 8, 9)],
                              "value": [4., 5., future, -future]})
            yield from table.select(columns).to_batches()

        provider.iter_batches_at = scan
        received, _ = run_causal_entry(entry, Context({}), (original,), None, {
            "plan": _daily(decision=decision), "inherited_lineage": [],
            "partition_identities": {"bars": {"2024-01": [ref().source_identity]}},
            "source_timezones": {"bars": None}, "direct_sources": {"bars": ref().to_dict()},
        })
        assert received == expected


def test_direct_session_keeps_each_days_values_and_trace(tmp_path, monkeypatch):
    provider = Provider()
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    source = table_input(tmp_path)
    readers = CausalArchiveReaders()

    def run(decision, cache):
        plan = parse_causal_plan(_daily(decision=decision))
        received = []

        def entry(context, inputs, output):
            for batch in inputs[0].iter_batches(columns=("value",)):
                received.extend(batch["value"].to_pylist())
            return ()

        _, facts = run_causal_entry(entry, Context({}), (source,), None, {
            "plan": plan.to_dict(), "inherited_lineage": [],
            "partition_identities": {"bars": {"2024-01": [ref().source_identity]}},
            "source_timezones": {"bars": "Asia/Shanghai"},
            "direct_sources": {"bars": ref().to_dict()},
        }, archive_readers=cache)
        return received, facts

    try:
        days = ("2024-01-08T09:30:00+08:00", "2024-01-09T09:30:00+08:00")
        expected = [run(day, None) for day in days]
        actual = [run(day, readers) for day in days]
        assert actual == expected
        assert actual[0][0] == [4., 5.]
        assert actual[1][0] == [4., 5., 8.]
        assert actual[0][1] != actual[1][1]
    finally:
        readers.close()


def test_supervisor_direct_input_needs_no_parquet_manifest(tmp_path, monkeypatch):
    import research_pipeline.runtime.adapters.common as common
    provider = Provider()
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    monkeypatch.setattr(common, "_input_data_bundle", lambda *args: {
        "references": {"prices": ref().to_dict()}, "admitted_plan_hashes": {"prices": "plan"}})
    monkeypatch.setattr(common, "_input_external_root", lambda *args: tmp_path)
    plan = parse_causal_plan(_daily())
    admitted = SimpleNamespace(plan_hash="plan", minute_timezone=None,
                               temporal_selection=SimpleNamespace(source_timezone="Asia/Shanghai"))
    node = SimpleNamespace(inputs={"bars": SimpleNamespace(artifact_ref=SimpleNamespace(artifact_type="data.query.v1"))})
    (tmp_path / "data").mkdir()
    result = _causal_inputs(node, SimpleNamespace(admitted_plans={"prices": admitted}), plan)
    inputs, identities, zones = result
    assert inputs[0].content == b""
    assert dict(inputs[0].files) == {ref().relative_path: ref().descriptor_hash}
    assert inputs[0].artifact.artifact_key == ref().source_identity
    assert identities == {"bars": {"2024-01": [ref().source_identity]}}
    assert result.direct_sources == {"bars": ref().to_dict()}


def test_direct_request_tracks_completion_and_requires_temporal_clock(tmp_path, monkeypatch):
    provider = Provider(temporal=True)
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    descriptor = {"source_kind": "direct", "direct_reference": ref().to_dict(), "direct_root": str(tmp_path),
                  "source_identity": ref().source_identity, "schema_hash": ref().schema_hash,
                  "source_revision_hash": ref().source_revision_hash, "admitted_plan_hash": "plan"}
    requests = ProjectRequestTableInput(port="data", artifact_type="data.query.v1", source_identity="bundle",
                                       source_root=tmp_path, requests={"prices": descriptor})
    table = requests.request("prices")
    with pytest.raises(ValueError, match="consumer_time_required"):
        list(table.iter_batches(columns=("value",)))
    with pytest.raises(ValueError, match="fully_consumed"):
        table.assert_complete()
    other = ProjectRequestTableInput(port="data", artifact_type="data.query.v1", source_identity="bundle",
                                    source_root=tmp_path, requests={"prices": descriptor})
    table = other.request("prices")
    assert pa.Table.from_batches(list(table.iter_batches(columns=("value",), consumer_time="2024-01-08")))["value"].to_pylist() == [5.]
    assert other.consumption_trace()["prices"]["row_count"] == 1


def test_real_duckdb_request_and_causal_worker_do_not_materialize(tmp_path):
    import duckdb
    from research_pipeline.catalog import DuckDBSourceInspector
    from research_pipeline.data_plane import DatasetArtifactRef, DataPlaneExecutionBudget
    from research_pipeline.data_plane.service import reference_dataset_plan
    from test_data_plane_provider_contract import _plan, _rows, _execution_estimate

    plan = _plan()
    rows = pa.table(_rows())
    database = tmp_path / "synthetic.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.register("rows", rows)
        connection.execute('CREATE TABLE "' + plan.object_name + '" AS SELECT * FROM rows')
    revision = DuckDBSourceInspector(database, source_profile=plan.source_profile,
                                    environment=plan.environment).observe_current_schema(plan.object_name)
    plan = replace(plan, expected_schema_revision=revision.schema_revision)
    result = reference_dataset_plan(plan=plan, data_db=database, artifact_root=tmp_path / "data",
        execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        execution_estimate=_execution_estimate(plan), scratch_root=tmp_path / "scratch")
    reference = DatasetArtifactRef.from_dict(result["reference"])
    descriptor = {"source_kind": "direct", "direct_reference": reference.to_dict(),
        "direct_root": str(tmp_path / "data"), "admitted_plan_hash": plan.plan_hash,
        "source_identity": reference.source_identity, "schema_hash": reference.schema_hash,
        "source_revision_hash": reference.source_revision_hash}
    requests = ProjectRequestTableInput(port="bars", artifact_type="data.query.v1", source_identity="bundle",
                                       source_root=tmp_path, requests={"prices": descriptor})
    handle = requests.request("prices")
    batches = list(handle.iter_batches(columns=plan.query.field_ids, batch_size=1))
    assert sum(batch.num_rows for batch in batches) == 3
    assert requests.consumption_trace()["prices"]["row_count"] == 3

    payload = _daily(decision="2025-01-03T09:30:00+08:00")
    date_field = plan.event_time_field
    close_field = "fld_equity_daily_close"
    payload["sources"][0].update(columns=[date_field, close_field], observation_column=date_field,
                                  available_column=date_field)
    payload["sources"][0]["daily_time"]["sessions"] = ["2025-01-02", "2025-01-03", "2025-01-06"]
    payload["work_items"][0].update(window_start="2025-01-02T15:00:00+08:00",
                                    window_end="2025-01-03T09:30:00+08:00",
                                    source_partitions={"bars": ["2025-01"]})
    causal = parse_causal_plan(payload)
    path = tmp_path / "data" / reference.relative_path
    original = ProjectTableInput(port="bars", artifact_type="data.query.v1",
        source_identity=reference.source_identity, source_root=tmp_path / "data",
        files=({"relative_path": reference.relative_path, "byte_size": path.stat().st_size},))
    received = []

    def entry(context, inputs, output_root):
        for batch in inputs[0].iter_batches(columns=(close_field,), batch_size=1):
            received.extend(batch.column(0).to_pylist())
        return ()

    _, facts = run_causal_entry(entry, Context({}), (original,), None, {
        "plan": causal.to_dict(), "inherited_lineage": [],
        "partition_identities": {"bars": {"2025-01": [reference.source_identity]}},
        "source_timezones": {"bars": "Asia/Shanghai"},
        "direct_sources": {"bars": reference.to_dict()},
    })
    assert received == [10., 12.]
    assert facts["lineage"][0]["source_partition_ids"] == [reference.source_identity]
    assert not list(tmp_path.rglob("*.parquet"))
    assert result["database_fingerprint_before"] == result["database_fingerprint_after"]

    import json
    import subprocess
    import sys
    wire = _wire_request(tmp_path, {"prices": descriptor, "private": {}}, {"prices_request_id": "prices"})
    wire_path = tmp_path / "request-wire.json"
    wire_path.write_text(json.dumps(wire), encoding="utf-8")
    child = subprocess.run([sys.executable, "-B", "-c", '''
import json, sys
from pathlib import Path
from research_pipeline.runtime.project_operator_worker import _load_input
payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
inputs = _load_input(payload, attempt_root=Path(sys.argv[1]).parent, run_id="run", attempt_id="attempt")
assert inputs.request_ids == ("prices",)
handle = inputs.request("prices")
list(handle.iter_batches(columns=("fld_equity_daily_close",), batch_size=1))
print(json.dumps(inputs.consumption_trace()))
''', str(wire_path)], capture_output=True, text=True, timeout=60)
    assert child.returncode == 0, child.stderr
    trace = json.loads(child.stdout)
    assert trace["prices"] == {"source_identity": reference.source_identity,
        "schema_hash": reference.schema_hash, "columns": ["fld_equity_daily_close"], "row_count": 3}
    assert not list(tmp_path.rglob("*.parquet"))
    with duckdb.connect(str(database)) as connection:
        connection.execute('UPDATE "' + plan.object_name + '" SET close = 99')
    from research_pipeline.runtime.project_operator_worker import _load_input
    from research_pipeline.data_plane.errors import SnapshotIntegrityError
    loaded = _load_input(wire, attempt_root=tmp_path, run_id="run", attempt_id="attempt")
    with pytest.raises(SnapshotIntegrityError):
        loaded.request("prices")


def test_daily_timestamp_pushdown_keeps_midnight_business_dates():
    from datetime import datetime
    from research_pipeline.runtime.project_causal_worker import _direct_window_filters
    plan = parse_causal_plan(_daily())
    dataset = SimpleNamespace(schema=pa.schema([("date", pa.timestamp("us"))]))
    filters = _direct_window_filters(dataset, plan.sources[0], plan.work_items[0], None)
    assert [(item.operator, item.value) for item in filters] == [
        ("ge", datetime(2024, 1, 4)), ("lt", datetime(2024, 1, 9))]


def test_causal_direct_descriptor_rejects_other_source_identity(tmp_path):
    original = table_input(tmp_path)
    with pytest.raises(ValueError, match="identity_mismatch"):
        original.resolve_causal_direct_source(replace(ref(), source_identity="e" * 64))


def _wire_request(tmp_path, descriptors, parameters):
    from research_pipeline.runtime.project_operator_runtime import _request_table_descriptors
    return {"input_kind": "request_tables", "invocation": {"run_id": "run", "attempt_id": "attempt"},
            "port": "data", "artifact_type": "data.columnar-bundle.v1", "source_identity": "bundle",
            "source_root": str(tmp_path), "requests": _request_table_descriptors(descriptors, parameters)}


def _direct_descriptor(tmp_path):
    return {"source_kind": "direct", "direct_reference": ref().to_dict(), "direct_root": str(tmp_path),
            "source_identity": ref().source_identity, "schema_hash": ref().schema_hash,
            "source_revision_hash": ref().source_revision_hash, "admitted_plan_hash": "plan",
            "admission": {"field_ids": ["date", "value"]}}


def test_request_wire_preserves_pit_admission_and_consumption(tmp_path, monkeypatch):
    import json
    from research_pipeline.runtime.project_operator_worker import _load_input
    provider = Provider(temporal=True)
    monkeypatch.setattr(ArtifactResolver, "resolve", lambda self, reference: provider)
    descriptor = _direct_descriptor(tmp_path)
    wire = _wire_request(tmp_path, {"prices": descriptor, "private": {}}, {"prices_request_id": "prices"})
    assert [item["request_id"] for item in wire["requests"]] == ["prices"]
    assert "files" not in wire["requests"][0]
    assert wire["requests"][0]["direct_reference"] == ref().to_dict()
    inputs = _load_input(json.loads(json.dumps(wire)), attempt_root=tmp_path, run_id="run", attempt_id="attempt")
    assert inputs.admission("prices") == descriptor["admission"]
    with pytest.raises(ValueError, match="unknown_request"):
        inputs.request("private")
    handle = inputs.request("prices")
    stream = handle.iter_batches(columns=("value",), batch_size=1, consumer_time="2024-01-08T09:30:00+08:00")
    next(stream)
    with pytest.raises(ValueError, match="fully_consumed"):
        inputs.consumption_trace()
    list(stream)
    assert inputs.consumption_trace() == {"prices": {"source_identity": ref().source_identity,
        "schema_hash": ref().schema_hash, "columns": ["value"], "row_count": 1}}
    assert provider.calls[0][0] == "temporal"
    assert provider.calls[0][1]["consumer_time"] == "2024-01-08T09:30:00+08:00"


@pytest.mark.parametrize("change", ["identity", "files", "duplicate", "invocation"])
def test_request_wire_rejects_mismatched_descriptor(tmp_path, change):
    from research_pipeline.runtime.project_operator_worker import _load_input
    wire = _wire_request(tmp_path, {"prices": _direct_descriptor(tmp_path)}, {"prices_request_id": "prices"})
    if change == "identity":
        wire["requests"][0]["source_identity"] = "e" * 64
    elif change == "files":
        wire["requests"][0]["files"] = []
    elif change == "duplicate":
        wire["requests"].append(dict(wire["requests"][0]))
    else:
        wire["invocation"]["attempt_id"] = "another"
    with pytest.raises(ValueError):
        _load_input(wire, attempt_root=tmp_path, run_id="run", attempt_id="attempt")


def test_request_wire_preserves_original_parquet_descriptor(tmp_path):
    import pyarrow.parquet as pq
    from research_pipeline.runtime.project_operator_worker import _load_input
    path = tmp_path / "old.parquet"
    pq.write_table(pa.table({"value": [1, 2]}), path)
    descriptor = {"source_identity": "old", "schema_hash": "a" * 64,
                  "files": ({"relative_path": path.name, "byte_size": path.stat().st_size},)}
    wire = _wire_request(tmp_path, {"old": descriptor}, {"old_request_ids": ["old"]})
    inputs = _load_input(wire, attempt_root=tmp_path, run_id="run", attempt_id="attempt")
    table = pa.Table.from_batches(list(inputs.request("old").iter_batches(columns=("value",))))
    assert table["value"].to_pylist() == [1, 2]
    assert inputs.consumption_trace()["old"]["row_count"] == 2


def test_real_temporal_request_cross_process_keeps_revision_cutoff(tmp_path):
    import json
    import subprocess
    import sys
    import duckdb
    from research_pipeline.catalog import DuckDBSourceInspector
    from research_pipeline.data_plane import DatasetArtifactRef, DataPlaneExecutionBudget
    from research_pipeline.data_plane.service import reference_dataset_plan
    from test_temporal_query_selection_regressions import _forecast_plan, _forecast_rows, _estimate, PROFIT

    plan = _forecast_plan()
    rows = pa.Table.from_pylist(_forecast_rows())
    database = tmp_path / "temporal.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.register("rows", rows)
        connection.execute('CREATE TABLE "' + plan.object_name + '" AS SELECT * FROM rows')
    revision = DuckDBSourceInspector(database, source_profile=plan.source_profile,
                                    environment=plan.environment).observe_current_schema(plan.object_name)
    plan = replace(plan, expected_schema_revision=revision.schema_revision)
    result = reference_dataset_plan(plan=plan, data_db=database, artifact_root=tmp_path / "data",
        execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 1024, 1),
        execution_estimate=_estimate(plan, 3, temp_bytes=1024), scratch_root=tmp_path / "scratch")
    reference = DatasetArtifactRef.from_dict(result["reference"])
    descriptor = {"source_kind": "direct", "direct_reference": reference.to_dict(),
        "direct_root": str(tmp_path / "data"), "admitted_plan_hash": plan.plan_hash,
        "source_identity": reference.source_identity, "schema_hash": reference.schema_hash,
        "source_revision_hash": reference.source_revision_hash, "admission": {"field_ids": list(plan.query.field_ids)}}
    wire = _wire_request(tmp_path, {"forecast": descriptor}, {"forecast_request_id": "forecast"})
    wire_path = tmp_path / "request-wire.json"
    wire_path.write_text(json.dumps(wire), encoding="utf-8")
    child = subprocess.run([sys.executable, "-B", "-c", '''
import json, sys
from pathlib import Path
from research_pipeline.runtime.project_operator_worker import _load_input
payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
values = []
for cutoff in ("2025-01-20T16:00:00+08:00", "2025-01-30T16:00:00+08:00"):
    inputs = _load_input(payload, attempt_root=Path(sys.argv[1]).parent, run_id="run", attempt_id="attempt")
    assert inputs.admission("forecast")["field_ids"]
    batches = list(inputs.request("forecast").iter_batches(columns=(sys.argv[2],), batch_size=1, consumer_time=cutoff))
    values.append([float(value) for batch in batches for value in batch.column(0).to_pylist()])
    assert inputs.consumption_trace()["forecast"]["row_count"] == 1
print(json.dumps(values))
''', str(wire_path), PROFIT], capture_output=True, text=True, timeout=60)
    assert child.returncode == 0, child.stderr
    assert json.loads(child.stdout) == [[-10.], [20.]]
    assert not list(tmp_path.rglob("*.parquet"))


@pytest.mark.parametrize("failure", [None, RuntimeError, KeyboardInterrupt])
def test_read_anchors_live_only_until_worker_shutdown(tmp_path, monkeypatch, failure):
    from contextlib import contextmanager, nullcontext
    from research_pipeline.data_plane import direct_sources as direct
    from research_pipeline.data_plane.verification_lifecycle import activate_artifact_verification

    opened, active = [], []

    @contextmanager
    def connect(path):
        handle = object()
        active.append(handle)
        opened.append(handle)
        try:
            yield handle
        finally:
            active.remove(handle)

    monkeypatch.setattr(direct, "open_direct_connection", connect)
    readers = CausalArchiveReaders()
    with pytest.raises(failure) if failure else nullcontext():
        try:
            with activate_artifact_verification(readers.verification):
                for day in range(3):
                    with readers.verification.direct_reads.work_item():
                        for scan in (False, True):
                            with direct._direct_read(tmp_path / "bars", False, scan=scan) as (connection, proof):
                                assert proof is None and (connection is opened[0]) == (not scan)
                                if day == 2 and scan and failure:
                                    raise failure()
                    assert active == [opened[0]]
        finally:
            readers.close()
    assert len(opened) == 4 and not active
