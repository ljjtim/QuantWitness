from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path

import pytest

from research_pipeline.cli import main
from research_pipeline.cli.discovery import artifact_describe
from research_pipeline.cli.parser import build_parser
from research_pipeline.operations.capabilities import load_capability_manifest
from research_pipeline.platform.metric_contracts import (
    UnreachableMetricError,
    build_mainline_metric_registry,
)
from research_pipeline.results import ResultTableSpec
from research_pipeline.runtime.store import EventStore


def test_artifact_discovery_closes_metric_result_binding() -> None:
    discovery = artifact_describe("data.columnar-bundle.v1")
    artifact = discovery["items"][0]
    metric = next(item for item in artifact["metrics"] if item["metric_ref"] == "data.row_count@1.0.0")
    table = next(item for item in artifact["schema"]["result_tables"] if metric["metric_ref"] in item["metric_refs"])
    producer = next(item for item in artifact["producers"] if item["operator_id"] == "data.columnar.materialize")
    assert metric["unit"] == "rows"
    assert table["path_prefix"] == "observation"
    assert {item["name"]: item["dtype"] for item in table["fields"]} == metric["output_schema"]
    assert artifact["schema"]["dynamic_dataset_fields"]["required_input"] == "catalog_lock"
    result_table = ResultTableSpec(
        table_id="observations", role="primary", source_node_id="source",
        source_port=producer["port"], artifact_type=artifact["artifact_type"],
        schema_id=table["schema_id"], path_prefix=table["path_prefix"],
    )
    registry = build_mainline_metric_registry()
    producers = (("source", producer["port"], artifact["artifact_type"]),)
    proof, = registry.prove((metric["metric_ref"],), producers, (result_table,))
    assert proof.result_schema_id == table["schema_id"]
    with pytest.raises(UnreachableMetricError) as failure:
        registry.prove((metric["metric_ref"],), producers, (replace(result_table, schema_id="wrong.schema.v1"),))
    assert "expected_schema_id=data.columnar-bundle.metrics.v1" in str(failure.value)
    assert "wrong.schema.v1" in str(failure.value)


def test_catalog_suggestion_contains_required_lock() -> None:
    discovery = artifact_describe("data.columnar-bundle.v1")
    command, = discovery["next_commands"]
    parsed = build_parser().parse_args(command.replace("<query>", "daily").replace("<持久Catalog-Lock目录>", "my-lock").split()[3:])
    assert parsed.catalog_lock == "my-lock"
    text = json.dumps(load_capability_manifest(), ensure_ascii=False)
    assert "可省略时使用内置默认 Lock" not in text
    assert "Catalog 搜索必须显式提供持久 Catalog Lock" in text


def test_doctor_json_preserves_target_and_next_action(tmp_path: Path, capsys) -> None:
    good = tmp_path / "good" / "run"
    bad = tmp_path / "bad" / "run"
    events = EventStore(good)
    (good / "checkpoints").mkdir()
    for state in ("created", "planned", "running", "succeeded"):
        events.append("a" * 64, "run_status_changed", {"status": state}, command_id=state)
    (good / "operator-dag-run.json").write_text(json.dumps({"run_id": "a" * 64}), encoding="utf-8")
    bad.mkdir(parents=True)
    (bad / "operator-dag-run.json").write_text("{}", encoding="utf-8")
    assert main(["doctor", "--run-root", str(good), "--run-root", str(bad), "--json"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_code"] == "doctor_failed"
    assert payload["data"]["doctor_status"] == "fail"
    findings = payload["data"]["findings"]
    assert [item["status"] for item in findings] == ["pass", "fail"]
    assert findings[1]["object_id"] == str(bad.resolve())
    assert findings[1]["code"] == "doctor.runtime_invalid"
    assert "checkpoints" in findings[1]["next_action"]


@pytest.mark.parametrize("required", [False, True])
def test_package_rejects_retired_reproduction_contract(required: bool) -> None:
    from types import SimpleNamespace

    from research_pipeline.packages.models import ResearchPackageError
    from research_pipeline.packages.operator_graph import compile_operator_graph_package

    class Admission:
        registry_hash = "a" * 64

        def admit(self, recipe):
            raise AssertionError("旧字段必须在算子准入前拒绝")

        def require_operator(self, operator_id, operator_version):
            raise AssertionError("旧字段必须在算子查询前拒绝")

    payload = dict.fromkeys((
        "contract_version", "research_id", "as_of", "requests", "root_seed",
        "fixed_clock", "graph", "result",
    ))
    payload["reproduction"] = {"study_proof_required": required}
    with pytest.raises(ResearchPackageError, match="未知=.*reproduction"):
        compile_operator_graph_package(
            SimpleNamespace(spec_payload=payload),
            query_result=SimpleNamespace(queries=()), admission=Admission(),
        )
