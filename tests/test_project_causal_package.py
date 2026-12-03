"""真实 ResearchPackage 编译证明项目因果声明进入正式图和结果表。"""

from copy import deepcopy
from datetime import datetime, timezone
import json

import pytest
import yaml

from research_pipeline.extensions import build_admitted_operator_registry
from research_pipeline.packages import compile_research_package, load_research_package
from research_pipeline.platform.project_causal_contract import parse_causal_plan
from research_pipeline.research import (
    EstimandSpec,
    FeatureSetArtifact,
    HypothesisSpec,
    LabelArtifact,
    ResearchSemantics,
    ResearchTimeWindow,
)
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.operator_registry import compile_operator_graph_dag
from observation_package_support import copy_observation_package
from test_project_operator_causal_outputs import _plan, _registry


def _research_semantics() -> ResearchSemantics:
    feature = FeatureSetArtifact.build(
        feature_id="feature.project.causal",
        artifact_id="artifact.feature.project.causal",
        entity_keys=("event_id",),
        value_fields=("value",),
        time_window=ResearchTimeWindow(
            datetime(2024, 2, 2, 10, tzinfo=timezone.utc),
            datetime(2024, 2, 2, 10, tzinfo=timezone.utc),
            datetime(2024, 2, 1, 9, tzinfo=timezone.utc),
            datetime(2024, 2, 2, 10, tzinfo=timezone.utc),
        ),
        schema_hash="1" * 64,
        transform_lineage_hash="2" * 64,
        source_revision_hash="3" * 64,
        preprocessing_order=("project_causal",),
    )
    label = LabelArtifact.build(
        label_id="label.project.causal",
        artifact_id="artifact.label.project.causal",
        entity_keys=("event_id",),
        value_field="value",
        time_window=ResearchTimeWindow(
            datetime(2024, 2, 2, 10, tzinfo=timezone.utc),
            datetime(2024, 2, 3, 10, tzinfo=timezone.utc),
            datetime(2024, 2, 2, 10, tzinfo=timezone.utc),
            datetime(2024, 2, 2, 11, tzinfo=timezone.utc),
        ),
        schema_hash="4" * 64,
        source_lineage_hash="2" * 64,
        source_revision_hash="3" * 64,
        visibility_policy_hash="5" * 64,
        revision_policy="point_in_time",
        training_only=True,
    )
    estimand = EstimandSpec.build(
        estimand_id="estimand.project.causal",
        label_id=label.label_id,
        population="fixture.project.causal",
        sample_policy="point_in_time",
        statistic="materialized_row_count",
        unit="rows",
        direction="two_sided",
        metric_refs=("data.row_count@1.0.0",),
    )
    hypothesis = HypothesisSpec.build(
        hypothesis_id="hypothesis.project.causal",
        estimand_id=estimand.estimand_id,
        hypothesis_kind="exploratory",
        direction="two_sided",
        primary_metric_ref="data.row_count@1.0.0",
        preregistration_hash=None,
        requested_claim_level="research_observation",
    )
    return ResearchSemantics.build(
        decision_at=datetime(2024, 2, 2, 10, tzinfo=timezone.utc),
        features=(feature,),
        labels=(label,),
        estimands=(estimand,),
        hypotheses=(hypothesis,),
    )


@pytest.mark.parametrize("kind", ["feature", "label"])
def test_real_research_package_compiles_causal_extension_and_binds_plan_identity(tmp_path, kind):
    package_root = copy_observation_package(tmp_path / "package")
    spec_path = package_root / "spec/research.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    spec["as_of"] = "2024-02-29"
    spec["fixed_clock"] = "2024-03-01T00:00:00+08:00"
    spec["research_semantics"] = _research_semantics().to_dict()
    causal_plans = {}
    for causal_kind in ("feature", "label"):
        causal = json.loads(
            json.dumps(_plan(causal_kind).to_dict()).replace("2026-01", "2024-02")
        )
        request_id = f"request-{causal_kind}"
        causal["sources"][0]["request_id"] = request_id
        causal_plans[causal_kind] = causal
        spec["requests"].append({
            "request_id": request_id, "dataset_id": "fixture.causal_prices", "dataset_version": 1,
            "field_ids": ["value", "obs", "available"], "purpose": causal_kind,
            "time_range": {"start": "2024-02-01", "end": "2024-02-29"},
            "universe": {"instruments": ["A"], "snapshot_id": None}, "filters": [],
            "sort": [{"field_id": "obs", "descending": False}],
            "budget": {"max_rows": 100, "max_bytes": 100000, "batch_size": 100},
            "adjustment": "unadjusted", "limit": None,
        })
        node_id = f"project_causal_{causal_kind}"
        spec["graph"]["nodes"].append({
            "node_id": node_id,
            "operator_id": f"research.test.causal-{causal_kind}",
            "operator_version": "1.0.0",
            "inputs": [{"input_port": "bars", "source_node_id": "data_plane", "source_output_port": "data"}],
            "parameters": {"causal_plan": causal},
            "strategies": [],
        })
        artifact_type = (
            "research.feature-set.v1"
            if causal_kind == "feature"
            else "research.label.v1"
        )
        spec["result"]["tables"].append({
            "table_id": f"project_causal_{causal_kind}_rows",
            "role": "diagnostic",
            "source_node_id": node_id,
            "source_port": "out",
            "artifact_type": artifact_type,
            "schema_id": f"research.test.causal-{causal_kind}.v1",
            "path_prefix": "out",
        })
    project_id = "causal-package-fixture"
    bundles = tuple(
        _registry(
            tmp_path / "project" / causal_kind,
            causal_kind,
            input_type="data.columnar-bundle.v1",
            project_id=project_id,
            return_bundle=True,
        )
        for causal_kind in ("feature", "label")
    )
    registry = build_admitted_operator_registry(
        bundles,
        builtin_registry=build_mainline_operator_registry(),
        expected_project_id=project_id,
    )
    plans = []
    for offset in (0, 1):
        payload = deepcopy(spec)
        target_node_id = f"project_causal_{kind}"
        target_node = next(
            item for item in payload["graph"]["nodes"] if item["node_id"] == target_node_id
        )
        declaration = target_node["parameters"]["causal_plan"]
        if offset:
            declaration["work_items"][0]["window_end"] = (
                "2024-02-02T09:59:00+08:00" if kind == "feature" else "2024-02-02T10:59:00+08:00"
            )
        spec_path.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False), encoding="utf-8")
        package = load_research_package(package_root)
        plan = compile_research_package(package, admission=registry)
        dag = compile_operator_graph_dag(plan, registry)
        project_node = next(node for node in dag.nodes if node.node_id == target_node_id)
        assert project_node.implementation_id in registry.implementation_identities
        assert plan.project_bundle_hashes == registry.bundle_hashes
        compiled_parameters = next(
            node for node in plan.recipe.nodes if node.node_id == target_node_id
        ).parameters
        assert parse_causal_plan(compiled_parameters["causal_plan"]).to_dict() == parse_causal_plan(declaration).to_dict()
        tables = [
            table
            for table in plan.result_spec.tables
            if table.source_node_id == target_node_id
        ]
        assert len(tables) == 1
        assert tables[0].artifact_type == (
            "research.feature-set.v1"
            if kind == "feature"
            else "research.label.v1"
        )
        assert tables[0].path_prefix == "out"
        assert {
            "data_plane",
            "project_causal_feature",
            "project_causal_label",
        } <= {
            node.node_id for node in dag.nodes
        }
        assert plan.metric_proofs
        plans.append(plan)
    assert plans[0].plan_hash != plans[1].plan_hash
    assert plans[0].recipe.recipe_hash != plans[1].recipe.recipe_hash
    assert plans[0].project_bundle_hashes == plans[1].project_bundle_hashes
