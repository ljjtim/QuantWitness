"""LEAN 正式结果闭包、能力边界与离线报告。"""
from datetime import datetime
import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.platform.lean_contract import LEAN_EXECUTION_SCHEMAS, encode_lean_execution_row
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.platform.lean_contract import (
    LEAN_ARTIFACT_TYPE, LEAN_SCHEMA_IDS, LEAN_PATHS, LEAN_SUPPORT_PATHS,
    LEAN_SIGNAL_SOURCE_SCHEMA_ID, LeanResultContractError, validate_lean_result_closure,
)
from research_pipeline.results import ResultTableSpec, ResultSpec, ResultStore, load_result_context, render_result_report

CODE = "000002.XSHE"
DAY = "2024-01-08"


def stamp(clock):
    return datetime.fromisoformat(DAY + "T" + clock + "+08:00")


@pytest.fixture
def lean_case():
    orders = [
        dict(order_id=1, event_id=1, status="Submitted", instrument_id=CODE, quantity=0,
             at=stamp("09:31:00").isoformat()),
        dict(order_id=1, event_id=2, status="Filled", instrument_id=CODE, quantity=100,
             at=stamp("09:32:00").isoformat(), price="10.01"),
    ]
    records = dict(orders=orders, fills=[dict(order_id=1, event_id=2, instrument_id=CODE,
        quantity=100, price="10.01", fee=0, trading_date=DAY)], daily=[dict(date=DAY, cash=8999, equity=9999)])
    tables = {
        name: pa.Table.from_pylist([encode_lean_execution_row(name, row) for row in records.get(name, ())], schema=schema)
        for name, schema in LEAN_EXECUTION_SCHEMAS.items()
    }
    tables["signal_source"] = pa.Table.from_pylist([{
        "event_id": "one", "entity_id": CODE, "decision_time": stamp("09:30:00"),
        "max_source_observation_time": stamp("09:29:00"), "max_source_available_time": stamp("09:30:00"),
        "source_partition_ids": ["2024-01"], "rank": 1,
    }])
    controls = {
        "lean/strategy-input.json": {"dates": [DAY], "symbols": [CODE], "initial_cash_units": 1000000},
        "lean/engine-status.json": {"status": "completed", "host_finished": True, "error": None},
        "lean/launcher-summary.json": {"state": {"Status": "Completed", "RuntimeError": ""}},
        "lean/account.json": {"cash": 8999, "equity": 9999, "positions": {CODE: 100}},
        "lean/algorithm-state.json": {},
        "lean/runtime-lock.json": {"files": {"engine.dll": "c" * 64}},
    }
    return SimpleNamespace(tables=tables, controls=controls)


def test_lean_semantic_registration_is_local_only():
    from research_pipeline.platform.semantic_governance import MAINLINE_SEMANTIC_PROMOTION_REVIEWS, LEAN_LOCAL_SEMANTIC_IDENTITIES
    assert LEAN_ARTIFACT_TYPE in LEAN_LOCAL_SEMANTIC_IDENTITIES["artifact_type"]
    assert not any("lean" in review.identity for review in MAINLINE_SEMANTIC_PROMOTION_REVIEWS)


def test_lean_closure_requires_actual_signal_producer():
    node = SimpleNamespace(node_id="strategy", inputs=[SimpleNamespace(input_port="signals", source_node_id="feature", source_output_port="features")])
    tables = [ResultTableSpec("lean_" + name, "primary" if name == "daily" else "diagnostic", "strategy", "simulation",
                              LEAN_ARTIFACT_TYPE, schema, LEAN_PATHS[name]) for name, schema in LEAN_SCHEMA_IDS.items()]
    with pytest.raises(LeanResultContractError, match="producer"):
        validate_lean_result_closure(node, ResultSpec.build(tuple(tables)))
    tables.append(ResultTableSpec("signals_source", "diagnostic", "feature", "features", "research.feature-set.v1", LEAN_SIGNAL_SOURCE_SCHEMA_ID, "features"))
    validate_lean_result_closure(node, ResultSpec.build(tuple(tables)))


def _publish_lean_result(tmp_path, lean_case):
    from research_pipeline.results import ResultAssembler
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore
    from tests.test_result_bundle import _write_succeeded_events, _data_reference, _proof, _spec

    run = tmp_path / "run"
    store = tmp_path / "results"
    external = ExternalArtifactStore(run / "external-artifacts")
    source_stage = external.prepare()
    (source_stage / "features").mkdir()
    pq.write_table(lean_case.tables["signal_source"], source_stage / "features/part-00000.parquet")
    source = external.commit(source_stage, artifact_name="features", artifact_type="research.feature-set.v1")
    stage = external.prepare()
    for name in LEAN_SCHEMA_IDS:
        directory = stage / LEAN_PATHS[name]
        directory.mkdir(parents=True)
        pq.write_table(lean_case.tables[name], directory / "part-00000.parquet")
    for relative, payload in lean_case.controls.items():
        target = stage / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(canonical_json(payload), encoding="utf-8")
    simulation = external.commit(stage, artifact_name="simulation", artifact_type=LEAN_ARTIFACT_TYPE)
    metric_stage = external.prepare()
    (metric_stage / "statistics").mkdir()
    pq.write_table(pa.table({"metric_ref": ["data.row_count@1.0.0"], "value": [3.0], "unit": ["rows"],
                            "sample_start": [DAY], "sample_end": [DAY], "sample_size": pa.array([3], type=pa.int64()), "status": ["computed"]}),
                   metric_stage / "statistics/part-00000.parquet")
    metric = external.commit(metric_stage, artifact_name="statistics", artifact_type="data.columnar-bundle.v1")
    outputs = {"feature": {"features": source.artifact_ref.to_dict()}, "strategy": {"simulation": simulation.artifact_ref.to_dict()},
               "statistics": {"statistics": metric.artifact_ref.to_dict()}}
    dag = {"contract_version": "test", "nodes": [{"node_id": name} for name in outputs], "edges": []}
    event_head = _write_succeeded_events(run, run_id="a" * 64, node_ids=tuple(outputs))
    record = {"contract_version": "research-runtime-operator-dag-run-v3", "status": "succeeded", "project_id": "research_package_test",
              "run_id": "a" * 64, "dag_id": typed_canonical_hash(dag), "dag": dag, "root_seed": 7,
              "fixed_clock": "2026-07-25T00:00:00+08:00", "mode": "deterministic_serial",
              "audit_environment": {"python": "test", "backend": "lean"}, "audit_manifest_digest": "c" * 64,
              "reused_nodes": [], "outputs": outputs, "completion_metadata": {}, "event_chain_head": event_head}
    (run / "operator-dag-run.json").write_text(canonical_json(record), encoding="utf-8")
    tables = [*_spec().tables, *(ResultTableSpec("lean_" + name, "diagnostic", "strategy", "simulation", LEAN_ARTIFACT_TYPE,
                                               schema, LEAN_PATHS[name]) for name, schema in LEAN_SCHEMA_IDS.items()),
              ResultTableSpec("signal_source", "diagnostic", "feature", "features", "research.feature-set.v1", LEAN_SIGNAL_SOURCE_SCHEMA_ID, "features")]
    bundle, directory, _ = ResultAssembler(store).finalize(
        run_root=run, project_id="research_package_test", package_hash="b" * 64, plan_hash="c" * 64,
        result_spec=ResultSpec.build(tuple(tables)), catalog_hashes={"prices": "d" * 64},
        data_references={"prices": _data_reference()}, metric_proofs=(_proof(),), implementation_manifest_hash="d" * 64,
        claim_level="research_observation", formal_input_request_ids=("prices",),
        input_claim_ceilings={"prices": "research_observation"},
    )
    run.rename(tmp_path / "unavailable-run")
    return bundle, directory, store


def test_lean_formal_result_report_without_run_root(tmp_path, lean_case):
    bundle, directory, store = _publish_lean_result(tmp_path, lean_case)
    assert ResultStore(store, create=False).verify(directory) == bundle
    assert not (tmp_path / "run").exists()
    snapshot = ResultStore(store, create=False).open_snapshot(directory,
        support_paths=LEAN_SUPPORT_PATHS)
    assert {row.schema_id for row in bundle.tables} >= set(LEAN_SCHEMA_IDS.values())
    assert json.loads(snapshot.support_bytes["lean/account.json"])["equity"] == 9999
    assert snapshot.read_table(LEAN_SCHEMA_IDS["orders"]).num_rows == 2
    context = load_result_context(directory, result_store=store)
    assert context.snapshot.bundle.result_id == bundle.result_id
    assert "3.0 rows" in render_result_report(context)
