"""金融快照的来源由正式表和图连接决定。"""

from types import SimpleNamespace
from pathlib import Path

import pytest

from research_pipeline.application.published_adjustment_snapshot import (
    SNAPSHOT_TABLE_SCHEMA,
    _published_snapshot_references,
    _snapshot_request_hashes,
    _snapshot_table,
)
from research_pipeline.application.research_plan_store import _recipe_ancestors
from research_pipeline.platform.operator_contracts import InputBinding, OperatorGraphRecipe, OperatorNodeRecipe
from research_pipeline.data_plane.minute_adjustment import ADJUSTMENT_SNAPSHOT_ARTIFACT
from research_pipeline.runtime.contracts import ArtifactRef
from research_pipeline.runtime.graph import Edge
from research_pipeline.runtime.project_operator_runtime import project_worker_adapter_hash
from test_lean_runtime_identity import _publish_plan, installation


@pytest.mark.parametrize("connected", [True, False])
def test_published_snapshot_references_follow_declared_names_and_edges(connected):
    data_type = "data.columnar-bundle.v1"
    snapshot = ArtifactRef("snapshot", ADJUSTMENT_SNAPSHOT_ARTIFACT, "a" * 64, "b" * 64)
    data = ArtifactRef("data", data_type, "c" * 64, "d" * 64)
    table = SimpleNamespace(
        table_id="year_finance", schema_id=SNAPSHOT_TABLE_SCHEMA, artifact_type=ADJUSTMENT_SNAPSHOT_ARTIFACT,
        source_node_id="published_cohorts", source_port="snapshot",
        artifact_key=snapshot.artifact_key, artifact_manifest_hash=snapshot.content_hash,
    )
    declaration = OperatorGraphRecipe.build(graph_id="financial",
        nodes=(
            _node("financial_rows", "data.columnar.materialize"),
            _node("venue_window", "data.minute.adjustment_snapshot",
                  inputs=(InputBinding("data", "financial_rows", "data"),)),
            _node("published_cohorts", "project.stocks.merge",
                  inputs=(InputBinding("cohort", "venue_window", "snapshot"),) if connected else ()),
            _node("other_branch", "project.other"),
        ),
    )
    ancestors = _recipe_ancestors(declaration, (table.source_node_id,))
    assert "other_branch" not in ancestors
    recipe = SimpleNamespace(nodes=tuple(node for node in declaration.nodes if node.node_id in ancestors))
    outputs = {"financial_rows": {"data": data}, "published_cohorts": {"snapshot": snapshot}}
    if connected:
        assert _published_snapshot_references(_snapshot_table((table,)), recipe, outputs) == (snapshot, data)
    else:
        with pytest.raises(ValueError, match="唯一正式列式数据"):
            _published_snapshot_references(table, recipe, outputs)


def _node(node_id, operator_id, *, inputs=(), parameters=None):
    return OperatorNodeRecipe(node_id, operator_id, "1.0.0", inputs, parameters or {}, ())


def test_snapshot_requests_follow_actual_input_roles_and_merge_ports():
    data_type = "data.columnar-bundle.v1"
    recipe = OperatorGraphRecipe.build(graph_id="financial",
        nodes=(
            _node("admission", "data.catalog.admission",
                  parameters={"request_ids": ["factor", "actions", "merge_calendar", "unused"]}),
            _node("data", "data.columnar.materialize"),
            _node("venue", "data.minute.adjustment_snapshot",
                  parameters={"factor_request_id": "factor", "corporate_action_request_id": "actions"}),
            _node("merge", "project.stocks.merge",
                  parameters={"calendar_request_id": "merge_calendar"}),
        ),
    )
    edges = (
        Edge("data", "data", "venue", "data", data_type),
        Edge("venue", "snapshot", "merge", "snapshot", ADJUSTMENT_SNAPSHOT_ARTIFACT),
    )
    plans = {key: SimpleNamespace(plan_hash=f"identity-{key}", source_profile="source")
             for key in ("factor", "actions", "merge_calendar")}
    plans["unused"] = SimpleNamespace(plan_hash="identity-unused", source_profile="other")
    assert _snapshot_request_hashes(recipe, SimpleNamespace(edges=edges), plans) == {
        key: plans[key].plan_hash for key in ("factor", "actions", "merge_calendar")}
    # 自定义合并器收到完整列式数据时，未声明单个请求也可能实际读取它。
    full_bundle = (*edges, Edge("data", "data", "merge", "side_input", data_type))
    with pytest.raises(ValueError, match="绑定主只读数据库"):
        _snapshot_request_hashes(recipe, SimpleNamespace(edges=full_bundle), plans)


def test_published_plan_revalidates_only_reached_implementations(tmp_path, installation, monkeypatch):
    from research_pipeline.application import research_plan_store
    from research_pipeline.platform.lean_runtime import freeze_lean_runtime

    target, _ = _publish_plan(tmp_path, freeze_lean_runtime(installation))
    validate = research_plan_store.validate_lean_runtime
    calls = []

    def track(payload, *, strict):
        calls.append(strict)
        return validate(payload, strict=strict)

    monkeypatch.setattr(research_plan_store, "validate_lean_runtime", track)
    extension = next((target / research_plan_store.PROJECT_BUNDLE_DIRECTORY).iterdir())
    extension.rename(tmp_path / "missing_unrelated_extension")
    research_plan_store.load_operator_graph_research_plan(
        target=target, published_source_node_id="data_plane", strict=True,
    )
    assert calls == []
    with pytest.raises((OSError, ValueError), match="bundle|路径|不存在"):
        research_plan_store.load_operator_graph_research_plan(
            target=target, published_source_node_id="lean_identity",
        )
    assert calls == [False]


def test_snapshot_worker_identity_tracks_financial_io_without_lean_execution(monkeypatch):
    port = SimpleNamespace(artifact_type=ADJUSTMENT_SNAPSHOT_ARTIFACT)
    manifest = SimpleNamespace(
        lean_algorithm=None,
        operator_spec=SimpleNamespace(input_ports=(port,), output_ports=(port,), strategy_roles=(), parameters=()),
    )
    read_bytes = Path.read_bytes
    changed = {"execution.py", "market_io.py", "project_causal_minute.py", "identity.py"}

    def read_changed(path):
        raw = read_bytes(path)
        return raw + b"\n" if path.name in changed else raw

    snapshot_identity = project_worker_adapter_hash(manifest)
    generic_identity = project_worker_adapter_hash()
    monkeypatch.setattr(Path, "read_bytes", read_changed)
    assert project_worker_adapter_hash(manifest) == snapshot_identity
    assert project_worker_adapter_hash() != generic_identity
    changed.add("project_operator_worker.py")
    assert project_worker_adapter_hash(manifest) != snapshot_identity
    changed.remove("project_operator_worker.py")
    changed.add("project_table_input.py")
    assert project_worker_adapter_hash(manifest) != snapshot_identity
