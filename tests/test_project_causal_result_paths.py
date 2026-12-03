"""项目因果端口的正式结果路径与运行产物保持一致。"""
from types import SimpleNamespace

import pytest

from research_pipeline.results.compiler import compile_result_spec


@pytest.mark.parametrize("kind,artifact,default", [
    ("feature", "research.feature-set.v1", "features"),
    ("label", "research.label.v1", "labels"),
])
@pytest.mark.parametrize("selected", [False, True])
@pytest.mark.parametrize("standardized", [False, True])
def test_project_causal_result_paths(kind, artifact, default, selected, standardized):
    keys = (["entity_id", "observation_session", "window_sessions", "feature_id"] if kind == "feature"
            else ["entity_id", "observation_session", "horizon_sessions"])
    causal = {"kind": kind, "output_port": "out", "key_columns": keys if standardized else ["event_id"]}
    source = SimpleNamespace(node_id="source", operator_id="project.source", operator_version="1", inputs=(), parameters={"causal_plan": causal})
    consumer = SimpleNamespace(node_id="consumer", operator_id="project.consumer", operator_version="1",
        inputs=(SimpleNamespace(source_node_id="source"),), parameters={})
    def resolve(operator_id, _version):
        return SimpleNamespace(output_ports=(SimpleNamespace(port="out", artifact_type=artifact if operator_id == "project.source" else "research.statistics.v1"),))
    tables = [dict(table_id="primary", role="primary", source_node_id="consumer", source_port="out",
        artifact_type="research.statistics.v1", schema_id="research.primary.v1", path_prefix="primary")]
    expected = default if standardized else "out"
    if selected:
        tables.append(dict(table_id="source", role="diagnostic", source_node_id="source", source_port="out",
            artifact_type=artifact, schema_id="research.source.v1", path_prefix=expected))
    result = compile_result_spec({"contract_version": "research-result-spec-v1", "tables": tables},
        recipe=SimpleNamespace(nodes=(source, consumer)), resolver=SimpleNamespace(require_operator=resolve),
        research_semantics=SimpleNamespace() if standardized else None)
    outputs = [item for item in result.tables if item.source_node_id == "source"]
    assert len(outputs) == 1
    assert outputs[0].path_prefix == expected
    if not selected:
        assert outputs[0].schema_id.startswith("research.causal-time.")
