from __future__ import annotations

import hashlib
import json
from pathlib import Path

import duckdb
import pytest
import yaml

from observation_package_support import copy_observation_package
from synthetic_catalog_fixture import synthetic_catalog_lock_root
from research_pipeline.cli import main
from research_pipeline.extensions import (
    build_admitted_operator_registry,
    load_project_operator_declaration,
    verify_project_operator_bundle,
)
from research_pipeline.runtime.contracts import ArtifactRef, ResourceBudget
from research_pipeline.runtime.errors import RuntimeWorkerError
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.project_operator_runtime import (
    ProjectRuntimeInput,
    execute_project_worker_attempt,
)


ROOT = Path(__file__).resolve().parents[1]
OPERATOR_ID = "project.identity.columnar"
PROJECT_ID = "public-extension-contract"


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
            VALUES ('000001.XSHE', DATE '2024-01-02', 10.0, 10.1, 1000.0)"""
        )


def _scaffold_and_build(tmp_path: Path, capsys) -> tuple[Path, Path]:
    extension = tmp_path / "extension"
    assert main([
        "operator", "scaffold",
        "--output", str(extension),
        "--project-id", PROJECT_ID,
        "--operator-id", OPERATOR_ID,
        "--format", "json",
    ]) == 0
    scaffold = _payload(capsys)["data"]
    assert Path(scaffold["declaration_path"]) == extension / "operator.yaml"
    assert Path(scaffold["source_root"]) == extension / "source"
    assert {item.relative_to(extension).as_posix() for item in extension.rglob("*") if item.is_file()} == {
        "README.md",
        "operator.yaml",
        "source/operator.py",
    }
    assert main([
        "operator", "validate",
        "--spec", str(extension / "operator.yaml"),
        "--source", str(extension / "source"),
        "--format", "json",
    ]) == 0
    validated = _payload(capsys)["data"]
    assert validated["bundle_path"] is None
    bundle_root = tmp_path / "bundles"
    assert main([
        "operator", "build",
        "--spec", str(extension / "operator.yaml"),
        "--source", str(extension / "source"),
        "--output", str(bundle_root),
        "--format", "json",
    ]) == 0
    built = _payload(capsys)["data"]
    bundle = Path(built["bundle_path"])
    assert verify_project_operator_bundle(bundle).bundle_hash == built["bundle_hash"]
    return extension, bundle


def test_scaffold_round_trips_validate_build_and_refuses_overwrite(
    tmp_path: Path,
    capsys,
) -> None:
    extension, _ = _scaffold_and_build(tmp_path, capsys)
    declaration = load_project_operator_declaration(
        extension / "operator.yaml",
        source_root=extension / "source",
    )
    assert declaration.operator_spec.input_ports[0].port == declaration.operator_spec.output_ports[0].port == "data"
    assert declaration.operator_spec.output_ports[0].artifact_type == "project.identity-observation.v1"
    assert declaration.project_artifact_types == ("project.identity-observation.v1",)
    readme = (extension / "README.md").read_text(encoding="utf-8")
    assert "project.identity-observation.v1" in readme
    assert "project_artifact_types" in readme
    assert declaration.operator_spec.input_ports[0].artifact_type == (
        "data.columnar-bundle.v1"
    )

    assert main([
        "operator", "scaffold",
        "--output", str(extension),
        "--project-id", PROJECT_ID,
        "--operator-id", OPERATOR_ID,
        "--format", "json",
    ]) == 1
    failed = _payload(capsys)
    assert failed["data"]["code"] == "scaffold_target_exists"


def test_scaffold_bundle_commits_declared_typed_output_in_worker(
    tmp_path: Path,
    capsys,
) -> None:
    _, bundle = _scaffold_and_build(tmp_path, capsys)
    registry = build_admitted_operator_registry(
        (bundle,),
        builtin_registry=build_mainline_operator_registry(),
    )
    token = registry.project_token(OPERATOR_ID, "1.0.0")
    assert token is not None
    content = b'{"contract_version":"isolated-columnar-input-v1"}'
    content_hash = hashlib.sha256(content).hexdigest()
    runtime_input = ProjectRuntimeInput(
        ArtifactRef(
            "data",
            "data.columnar-bundle.v1",
            "isolated-input",
            content_hash,
        ),
        content,
        hashlib.sha256(b"isolated-columnar-schema-v1").hexdigest(),
    )
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=token.implementation_id,
        node_id="identity",
        run_id="isolated-run",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(runtime_input,),
        parameters={},
        fixed_clock="2026-08-30T00:00:00+08:00",
        root_seed=0,
        budget=ResourceBudget(3_221_225_472, 1, 67_108_864, 30),
    )
    assert [(item.port, item.artifact_type, item.path.read_bytes()) for item in result.outputs] == [
        ("data", "project.identity-observation.v1", content)
    ]
    assert result.outputs[0].commit["relative_path"] == "data/content.bin"


def test_scaffold_bundle_enters_package_lint_and_admit(
    tmp_path: Path,
    capsys,
) -> None:
    _, bundle = _scaffold_and_build(tmp_path, capsys)
    package_root = copy_observation_package(tmp_path / "package")
    spec_path = package_root / "spec/research.yaml"
    specification = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    specification["graph"]["nodes"].append({
        "node_id": "project_identity",
        "operator_id": OPERATOR_ID,
        "operator_version": "1.0.0",
        "inputs": [{
            "input_port": "data",
            "source_node_id": "data_plane",
            "source_output_port": "data",
        }],
        "parameters": {},
        "strategies": [],
    })
    spec_path.write_text(
        yaml.safe_dump(specification, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )

    assert main([
        "package", "lint",
        "--package", str(package_root),
        "--extension-bundle", str(bundle),
        "--json",
    ]) == 0
    assert _payload(capsys)["data"]["execution_ready"] is False

    database = tmp_path / "source.duckdb"
    _daily_database(database)
    before = (database.stat().st_size, database.stat().st_mtime_ns)
    plan_root = tmp_path / "plan"
    assert main([
        "package", "admit",
        "--package", str(package_root),
        "--extension-bundle", str(bundle),
        "--catalog-lock", str(synthetic_catalog_lock_root()),
        "--data-db", str(database),
        "--output", str(plan_root),
        "--json",
    ]) == 0
    assert _payload(capsys)["data"]["execution_ready"] is True
    graph = json.loads(
        (plan_root / "operator-graph-plan.json").read_text(encoding="utf-8")
    )
    assert graph["project_admission"]["bundle_hashes"] == [bundle.name]
    assert before == (database.stat().st_size, database.stat().st_mtime_ns)


def test_validate_reports_missing_schema_and_invalid_entry_abi(
    tmp_path: Path,
    capsys,
) -> None:
    extension, _ = _scaffold_and_build(tmp_path, capsys)
    declaration_path = extension / "operator.yaml"
    declaration = yaml.safe_load(declaration_path.read_text(encoding="utf-8"))
    declaration.pop("permissions")
    declaration_path.write_text(
        yaml.safe_dump(declaration, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    assert main([
        "operator", "validate",
        "--spec", str(declaration_path),
        "--source", str(extension / "source"),
        "--format", "json",
    ]) == 1
    missing = _payload(capsys)
    assert missing["data"]["code"] == "declaration_schema_invalid"
    assert "declaration.permissions" in missing["data"]["missing_requirements"]

    fresh, _ = _scaffold_and_build(tmp_path / "fresh", capsys)
    source = fresh / "source/operator.py"
    source.write_text(
        "def run(context, inputs):\n    return None\n",
        encoding="utf-8",
    )
    assert main([
        "operator", "validate",
        "--spec", str(fresh / "operator.yaml"),
        "--source", str(fresh / "source"),
        "--format", "json",
    ]) == 1
    abi = _payload(capsys)
    assert abi["data"]["code"] == "entry_abi_invalid"


def test_validate_accepts_every_signature_the_worker_can_call_with_three_args(
    tmp_path: Path,
    capsys,
) -> None:
    extension, _ = _scaffold_and_build(tmp_path, capsys)
    source = extension / "source/operator.py"
    source.write_text(
        "def run(context, inputs, output_root=None, *, trace=False):\n"
        "    return None\n",
        encoding="utf-8",
    )
    assert main([
        "operator", "validate",
        "--spec", str(extension / "operator.yaml"),
        "--source", str(extension / "source"),
        "--format", "json",
    ]) == 0
    _payload(capsys)

    source.write_text(
        "def run(context, inputs, output_root, *, required):\n"
        "    return None\n",
        encoding="utf-8",
    )
    assert main([
        "operator", "validate",
        "--spec", str(extension / "operator.yaml"),
        "--source", str(extension / "source"),
        "--format", "json",
    ]) == 1
    assert _payload(capsys)["data"]["code"] == "entry_abi_invalid"


def test_worker_reports_uncommitted_output_with_repair_contract(
    tmp_path: Path,
    capsys,
) -> None:
    extension, _ = _scaffold_and_build(tmp_path, capsys)
    source = extension / "source/operator.py"
    source.write_text(
        "def run(context, inputs, output_root):\n    return None\n",
        encoding="utf-8",
    )
    bundle_root = tmp_path / "broken-bundles"
    assert main([
        "operator", "build",
        "--spec", str(extension / "operator.yaml"),
        "--source", str(extension / "source"),
        "--output", str(bundle_root),
        "--format", "json",
    ]) == 0
    bundle = Path(_payload(capsys)["data"]["bundle_path"])
    registry = build_admitted_operator_registry(
        (bundle,),
        builtin_registry=build_mainline_operator_registry(),
    )
    token = registry.project_token(OPERATOR_ID, "1.0.0")
    assert token is not None
    content = b"input"
    digest = hashlib.sha256(content).hexdigest()
    attempt = tmp_path / "broken-attempt"
    attempt.mkdir()
    with pytest.raises(RuntimeWorkerError) as captured:
        execute_project_worker_attempt(
            registry=registry,
            implementation_id=token.implementation_id,
            node_id="identity",
            run_id="broken-run",
            attempt_id="attempt-1",
            attempt_root=attempt,
            inputs=(ProjectRuntimeInput(
                ArtifactRef(
                    "data",
                    "data.columnar-bundle.v1",
                    "input",
                    digest,
                ),
                content,
                hashlib.sha256(b"schema").hexdigest(),
            ),),
            parameters={},
            fixed_clock="2026-08-30T00:00:00+08:00",
            root_seed=0,
            budget=ResourceBudget(3_221_225_472, 1, 67_108_864, 30),
        )
    assert captured.value.failure_payload["code"] == "project_output_not_committed"
