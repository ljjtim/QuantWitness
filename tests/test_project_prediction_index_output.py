"""项目预测资格通过可信输出接口封存，不反向导入模型运行时。"""
from datetime import date, datetime, timezone

import pyarrow as pa
import pytest

from research_pipeline.runtime.project_output import ProjectOutputRoot
from research_pipeline.runtime.walk_forward_model_execution import _load_table
from research_pipeline.research.dataframe_budget import PandasFrameBudget


def _table():
    now = datetime(2024, 1, 2, 9, 30, tzinfo=timezone.utc)
    return pa.Table.from_pylist([
        dict(entity_id=str(i), observation_session=date(2024, 1, 2),
             observation_time=now, decision_time=now, horizon_sessions=1,
             eligibility_available_time=now, lineage_hash="source")
        for i in range(9)
    ])


def test_prediction_index_writer_is_batch_independent_and_loadable(tmp_path):
    table = _table()
    metadata = []
    for size in (1, 4, 9):
        root = tmp_path/str(size)
        root.mkdir()
        output = ProjectOutputRoot(root)
        commit = output.write_prediction_index(
            port="index", relative_path="index-output", schema=table.schema,
            batches=table.to_batches(max_chunksize=size), semantics_hash="frozen-semantics",
            source_admission={"binding_id": "historical-universe"},
        )
        assert commit["publish_at_artifact_root"] is True
        assert commit["artifact_type"] == "research.model-prediction-index.v1"
        frame, facts = _load_table(root/"index-output", "prediction_index",
                                   frame_budget=PandasFrameBudget(32*1024**2))
        assert len(frame) == 9
        assert facts["semantics_hash"] == "frozen-semantics"
        assert facts["source_admission"]["binding_id"] == "historical-universe"
        assert len(facts["table_partitions"]["prediction_index"]) == 1
        metadata.append(facts)
    assert metadata[0] == metadata[1] == metadata[2]


@pytest.mark.parametrize("bad", ["schema", "path"])
def test_prediction_index_writer_keeps_output_boundaries(tmp_path, bad):
    table = _table()
    with pytest.raises(ValueError, match="schema_invalid|path_escape"):
        ProjectOutputRoot(tmp_path).write_prediction_index(
            port="index", relative_path="../outside" if bad == "path" else "index-output",
            schema=pa.schema([]) if bad == "schema" else table.schema,
            batches=table.to_batches(), semantics_hash="frozen-semantics", source_admission={},
        )


def test_controlled_worker_writes_index_without_framework_import(tmp_path):
    from importlib.metadata import version
    from research_pipeline.extensions import (
        OperatorSpec, PortSpec, compile_project_operator_bundle, project_source_hash,
        build_admitted_operator_registry,
    )
    from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
    from research_pipeline.runtime.contracts import ResourceBudget

    source = tmp_path/"source"
    source.mkdir()
    (source/"operator.py").write_text('''from datetime import date, datetime, timezone
import pyarrow as pa

def run(context, inputs, output_root):
    now = datetime(2024, 1, 2, 9, 30, tzinfo=timezone.utc)
    table = pa.Table.from_pylist([dict(entity_id='A', observation_session=date(2024, 1, 2),
        observation_time=now, decision_time=now, horizon_sessions=1,
        eligibility_available_time=now, lineage_hash='declared-universe')])
    return output_root.write_prediction_index(port='index', relative_path='index-output',
        schema=table.schema, batches=table.to_batches(), semantics_hash='frozen-semantics',
        source_admission={'binding_id': 'historical-universe'})
''', encoding="utf-8")
    budget = ResourceBudget(2*1024**3, 1, 64*1024**2, 60)
    spec = OperatorSpec.build(
        operator_id="project.example.prediction-index", operator_version="1.0.0",
        input_ports=(), output_ports=(PortSpec("index", "research.model-prediction-index.v1"),),
        parameters=(), strategy_roles=(), resource_profile=budget.to_dict(),
        determinism_mode="deterministic", seed_policy="none", code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    builtin = build_mainline_operator_registry()
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=tmp_path/"bundles", project_id="example",
        operator_spec=spec, entry_module="operator", entry_function="run",
        dependency_lock={"pyarrow": version("pyarrow")}, registered_operator_specs=builtin.operator_specs,
    )
    registry = build_admitted_operator_registry((bundle,), builtin_registry=builtin)
    attempt = tmp_path/"attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="index", run_id="run-1", attempt_id="attempt-1", attempt_root=attempt,
        inputs=(), parameters={}, fixed_clock="2024-01-03T00:00:00+00:00", root_seed=0, budget=budget,
    )
    assert len(result.outputs) == 1
    frame, facts = _load_table(result.outputs[0].path, "prediction_index",
                               frame_budget=PandasFrameBudget(32*1024**2))
    assert frame.entity_id.tolist() == ["A"]
    assert facts["semantics_hash"] == "frozen-semantics"
