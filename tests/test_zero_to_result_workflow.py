from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest
import yaml

from observation_package_support import copy_observation_package
from research_pipeline.cli import main
from research_pipeline.packages import (
    ResearchPackageError,
    compile_research_package,
    load_research_package,
)
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.results import ResultStore, load_result_context
from research_pipeline.workspace import initialize_workspace


ROOT = Path(__file__).resolve().parents[1]


def _payload(capsys) -> dict[str, object]:
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def _daily_database(path: Path) -> None:
    with duckdb.connect(str(path)) as connection:
        connection.execute(
            """CREATE TABLE daily_price_unadjusted(
                code VARCHAR, date DATE, open DOUBLE, close DOUBLE, low DOUBLE,
                high DOUBLE, volume DOUBLE, money DOUBLE, factor DOUBLE,
                high_limit DOUBLE, low_limit DOUBLE, avg DOUBLE,
                pre_close DOUBLE, paused TINYINT
            )"""
        )
        connection.execute(
            """INSERT INTO daily_price_unadjusted(code, date, open, close, volume)
            VALUES
                ('000001.XSHE', DATE '2024-01-02', 10.0, 10.1, 1000.0),
                ('000001.XSHE', DATE '2024-01-03', 10.1, 10.2, 1100.0),
                ('000001.XSHE', DATE '2024-01-04', 10.2, 10.3, 1200.0),
                ('000001.XSHE', DATE '2024-01-05', 10.3, 10.4, 1300.0)
            """
        )


def test_package_init_creates_current_operator_graph_without_infrastructure_node(
    tmp_path: Path,
    capsys,
) -> None:
    package_root = tmp_path / "package"
    assert main(["package", "init", str(package_root), "--json"]) == 0
    _payload(capsys)

    with pytest.raises(ResearchPackageError, match="sources/sources.yaml.sources"):
        load_research_package(package_root)
    package_payload = yaml.safe_load(
        (package_root / "package.yaml").read_text(encoding="utf-8")
    )
    spec = yaml.safe_load(
        (package_root / "spec/research.yaml").read_text(encoding="utf-8")
    )
    assert package_payload["builder_id"] == "operator_graph_plan_v1"
    assert spec["contract_version"] == "research-operator-graph-package-v2"
    assert all(
        node["operator_id"] != "data.catalog.admission"
        for node in spec["graph"]["nodes"]
    )
    assert spec["graph"]["nodes"] == []


def test_workspace_init_reuses_the_same_current_package_template(tmp_path: Path) -> None:
    workspace = initialize_workspace(tmp_path / "workspace")
    with pytest.raises(ResearchPackageError, match="sources/sources.yaml.sources"):
        load_research_package(workspace.package_root)
    package_payload = yaml.safe_load(
        (workspace.package_root / "package.yaml").read_text(encoding="utf-8")
    )
    spec = yaml.safe_load(
        (workspace.package_root / "spec/research.yaml").read_text(encoding="utf-8")
    )

    assert package_payload["builder_id"] == "operator_graph_plan_v1"
    assert spec["contract_version"] == "research-operator-graph-package-v2"
    assert all(
        node["operator_id"] != "data.catalog.admission"
        for node in spec["graph"]["nodes"]
    )


def test_package_rejects_caller_declared_catalog_admission(tmp_path: Path, capsys) -> None:
    package_root = copy_observation_package(tmp_path / "package")
    spec_path = package_root / "spec/research.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    data_node = next(
        node
        for node in spec["graph"]["nodes"]
        if node["operator_id"] == "data.columnar.materialize"
    )
    data_node["inputs"] = [{
        "input_port": "admission",
        "source_node_id": "admission",
        "source_output_port": "admission",
    }]
    spec["graph"]["nodes"].insert(0, {
        "node_id": "admission",
        "operator_id": "data.catalog.admission",
        "operator_version": "1.0.0",
        "inputs": [],
        "parameters": {
            "request_ids": ["daily_price"],
            "catalog_hash": "1" * 64,
            "pit_contract_hash": "2" * 64,
            "drift_proof_hash": "3" * 64,
        },
        "strategies": [],
    })
    spec_path.write_text(
        yaml.safe_dump(spec, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )

    with pytest.raises(
        ResearchPackageError,
        match="不得声明平台 Catalog admission 节点",
    ):
        compile_research_package(
            load_research_package(package_root),
            admission=build_mainline_operator_registry(),
        )


def test_package_admit_observes_drift_from_explicit_read_only_database(
    tmp_path: Path,
    capsys,
) -> None:
    package_root = copy_observation_package(tmp_path / "package")
    database = tmp_path / "source.duckdb"
    _daily_database(database)
    before = (database.stat().st_size, database.stat().st_mtime_ns)
    plan_root = tmp_path / "plan"
    from synthetic_catalog_fixture import synthetic_catalog_lock_root
    catalog_lock = synthetic_catalog_lock_root()

    assert main([
        "package",
        "admit",
        "--package",
        str(package_root),
        "--catalog-lock",
        str(catalog_lock),
        "--data-db",
        str(database),
        "--output",
        str(plan_root),
        "--json",
    ]) == 0
    result = _payload(capsys)["data"]

    assert result["execution_ready"] is True
    assert result["database_unchanged"] is True
    assert before == (database.stat().st_size, database.stat().st_mtime_ns)
    graph = json.loads(
        (plan_root / "operator-graph-plan.json").read_text(encoding="utf-8")
    )
    admission = next(
        node
        for node in graph["recipe"]["nodes"]
        if node["operator_id"] == "data.catalog.admission"
    )
    assert admission["node_id"] == "platform.catalog.admission"
    assert admission["parameters"]["catalog_hash"] != "0" * 64
    assert admission["parameters"]["drift_proof_hash"] != "0" * 64
    assert admission["parameters"]["pit_contract_hash"] != "0" * 64


def test_package_admit_no_longer_accepts_external_drift_bundle(capsys) -> None:
    assert main([
        "package",
        "admit",
        "--package",
        "package",
        "--drift-attestation",
        "drift.json",
        "--json",
    ]) == 2
    capsys.readouterr()


def test_default_package_completes_lint_admit_run_result_and_report(
    tmp_path: Path,
    capsys,
) -> None:
    package_root = tmp_path / "package"
    database = tmp_path / "source.duckdb"
    plan_root = tmp_path / "plan"
    artifact_root = tmp_path / "artifacts"
    handoff = tmp_path / "handoff.json"
    run_root = tmp_path / "run"
    result_store_root = tmp_path / "results"
    report = tmp_path / "report.md"
    from synthetic_catalog_fixture import synthetic_catalog_lock_root
    catalog_lock = synthetic_catalog_lock_root()
    _daily_database(database)
    before = (database.stat().st_size, database.stat().st_mtime_ns)

    copy_observation_package(package_root)
    assert main([
        "package", "lint", "--package", str(package_root), "--json",
    ]) == 0
    _payload(capsys)
    assert main([
        "package", "admit",
        "--package", str(package_root),
        "--catalog-lock", str(catalog_lock),
        "--data-db", str(database),
        "--output", str(plan_root),
        "--json",
    ]) == 0
    _payload(capsys)
    assert main([
        "run",
        "--persist-inputs",
        "--plan", str(plan_root),
        "--data-db", str(database),
        "--artifact-root", str(artifact_root),
        "--handoff-out", str(handoff),
        "--run-root", str(run_root),
        "--result-store", str(result_store_root),
        "--root-seed", "0",
        "--clock", "2024-01-09T00:00:00+08:00",
        "--json",
    ]) == 0
    run_payload = _payload(capsys)["data"]
    result_directory = Path(run_payload["result_directory"])
    store = ResultStore(result_store_root, create=False)
    bundle = store.verify(result_directory)
    assert bundle.contract_version == "research-result-v4"
    assert bundle.run.status == "succeeded"
    context = load_result_context(result_directory, result_store=result_store_root)
    assert context.snapshot.bundle == bundle
    metrics = context.metrics
    assert [item.metric_ref for item in metrics] == ["data.row_count@1.0.0"]
    assert metrics[0].value == 4.0
    assert metrics[0].sample_size == 4

    assert main([
        "report",
        "--result", str(result_directory),
        "--result-store", str(result_store_root),
        "--output", str(report),
        "--json",
    ]) == 0
    report_payload = _payload(capsys)["data"]
    assert report_payload["result_id"] == bundle.result_id
    assert report_payload["claim_level"] == context.claim_level
    assert report_payload["limitations"] == list(context.limitations)
    markdown = report.read_text(encoding="utf-8")
    assert bundle.result_id in markdown
    assert metrics[0].metric_ref in markdown
    assert before == (database.stat().st_size, database.stat().st_mtime_ns)
    from research_pipeline.data_plane import DatasetArtifactRef

    references = []
    for path in run_root.rglob("result.json"):
        payload = json.loads(path.read_text(encoding="utf-8"))
        data_bundle = payload.get("data_bundle")
        if isinstance(data_bundle, dict):
            references.extend(DatasetArtifactRef.from_dict(raw)
                              for raw in data_bundle.get("references", {}).values())
    assert references and all(reference.partitions for reference in references)
    assert not tuple(artifact_root.rglob("cache"))
