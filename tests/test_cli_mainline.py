from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from observation_package_support import OBSERVATION_PACKAGE, copy_observation_package
import research_pipeline.packages as packages_module
from research_pipeline import __version__
from research_pipeline.cli import main
from research_pipeline.cli.commands import COMMAND_MODULES
from research_pipeline.application.command_suggestion import render_powershell_command
from research_pipeline.cli.parser import FINAL_COMMANDS
from research_pipeline.packages import (
    MetricContract,
    ResearchPackage,
    initialize_research_package,
)
from research_pipeline.packages import delivery as package_delivery
from research_pipeline.packages.store import PACKAGE_FILES
from test_generic_lifecycle import _run_to_result
from test_mainline_research_package import _package_for_current_result


def _payload(capsys):
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def test_help_and_registry_expose_only_final_commands(capsys) -> None:
    assert main(["--help"]) == 0
    help_text = capsys.readouterr().out
    assert set(COMMAND_MODULES) == set(FINAL_COMMANDS)
    assert all(command in help_text for command in FINAL_COMMANDS)
    headings = ("常用研究主链", "底层分步编排", "运维与机器发现")
    assert sorted(help_text.index(heading) for heading in headings) == [help_text.index(heading) for heading in headings]
    for command in FINAL_COMMANDS:
        assert main([command, "--help"]) == 0
        command_help = capsys.readouterr().out
        if command == "workspace":
            assert "workspace init" in command_help and "底层分步控制" in command_help
        if command == "report":
            assert "--output report.html --format html" in command_help
    assert all("research_pipeline.v2" not in module for module in COMMAND_MODULES.values())


def test_version_reports_stable_mainline_release(capsys) -> None:
    assert main(["--version"]) == 0
    assert capsys.readouterr().out.strip() == f"QuantWitness {__version__}"


def test_python_module_utf8_help_matches_registry() -> None:
    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ, PYTHONUTF8="1", PYTHONPATH=str(root / "research_pipeline/src"))
    result = subprocess.run(
        [sys.executable, "-m", "research_pipeline", "--help"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    assert result.returncode == 0
    assert all(command in result.stdout for command in FINAL_COMMANDS)


def test_structured_cli_consumers_work_without_run_root(tmp_path, capsys) -> None:
    _, run_root, result_root, _, result_directory, _ = _run_to_result(
        tmp_path, "cli.structured-result"
    )
    run_root.rename(run_root.with_name("detached-run"))
    assert main([
        "report", "--result", str(result_directory), "--result-store", str(result_root), "--json",
    ]) == 0
    assert "n=120" in _payload(capsys)["data"]["report"]
    assert main([
        "compare", "--left-result", str(result_directory), "--right-result", str(result_directory),
        "--left-result-store", str(result_root), "--right-result-store", str(result_root), "--json",
    ]) == 0
    assert _payload(capsys)["data"]["comparison"]["comparable"] is True
    output = tmp_path / "exported"
    assert main([
        "export-result", "--result", str(result_directory), "--result-store", str(result_root),
        "--output", str(output), "--json",
    ]) == 0
    assert Path(_payload(capsys)["data"]["output"]).is_dir()


def test_package_compare_delegates_once_to_delivery_and_reports_package_scope(
    tmp_path,
    capsys,
    monkeypatch,
) -> None:
    package, plan = _package_for_current_result(tmp_path / "package-contract")
    package_root = initialize_research_package(tmp_path / "package-input")
    from test_result_bundle import _runtime_fixture, _data_reference
    from research_pipeline.results import ResultAssembler

    run_root, result_store, _ = _runtime_fixture(tmp_path / "package-result")
    _, result_directory, _ = ResultAssembler(result_store).finalize(
        run_root=run_root, project_id="research_package_test",
        package_hash=package.package_hash, plan_hash=plan.plan_hash,
        result_spec=plan.result_spec, metric_proofs=plan.metric_proofs,
        catalog_hashes={"prices": "a" * 64},
        data_references={"prices": _data_reference()},
        implementation_manifest_hash="b" * 64,
        claim_level="research_observation", formal_input_request_ids=("prices",),
        input_claim_ceilings={"prices": "research_observation"},
    )
    monkeypatch.setattr(
        packages_module,
        "load_research_package",
        lambda _path, **_kwargs: package,
    )
    monkeypatch.setattr(
        packages_module,
        "verify_package_source_provenance",
        lambda *_args, **_kwargs: {"status": "pass"},
    )
    calls = []
    original = package_delivery.compare_research_package_results

    def counted(*args, **kwargs):
        calls.append((args, kwargs))
        return original(*args, **kwargs)

    monkeypatch.setattr(
        package_delivery,
        "compare_research_package_results",
        counted,
    )

    assert main([
        "compare",
        "--package",
        str(package_root),
        "--left-result",
        str(result_directory),
        "--left-result-store",
        str(result_store),
        "--right-result",
        str(result_directory),
        "--right-result-store",
        str(result_store),
        "--json",
    ]) == 0
    comparison = _payload(capsys)["data"]["comparison"]
    assert len(calls) == 1
    assert comparison["comparable"] is True
    assert comparison["comparison_scope"] == (
        "package_contract_and_metric_facts"
    )

    common = ["--package", str(package_root), "--result", str(result_directory), "--result-store", str(result_store)]
    assert main(["report", *common, "--json"]) == 0
    assert package.display_name in _payload(capsys)["data"]["report"]
    destination = tmp_path / "package-export"
    assert main(["export-result", *common, "--output", str(destination), "--json"]) == 0
    assert (Path(_payload(capsys)["data"]["output"]) / "result.json").is_file()


def test_direct_compare_reports_metric_facts_only_and_package_not_checked(
    tmp_path,
    capsys,
) -> None:
    _, _, result_store, _, result_directory, _ = _run_to_result(
        tmp_path,
        "cli.direct-compare-scope",
    )

    assert main([
        "compare",
        "--left-result",
        str(result_directory),
        "--left-result-store",
        str(result_store),
        "--right-result",
        str(result_directory),
        "--right-result-store",
        str(result_store),
        "--json",
    ]) == 0
    data = _payload(capsys)["data"]
    assert data["comparison"]["comparison_scope"] == "formal_metric_facts"
    assert "未检查 package 合同" in data["comparison"]["scope_note"]
    assert "compare --package" in data["next_action"]


def test_package_compare_cli_rejects_contract_mismatch(
    tmp_path,
    capsys,
    monkeypatch,
) -> None:
    package, plan = _package_for_current_result(tmp_path / "package-contract")
    metric_ref = package.metric_contract.metrics[0]
    right_package = ResearchPackage.build(
        package_slug=package.package_slug,
        display_name=package.display_name,
        package_version=package.package_version,
        builder_id=package.builder_id,
        sources=package.sources,
        localizations=package.localizations,
        metric_contract=MetricContract.build(
            contract_id=package.metric_contract.contract_id,
            version=package.metric_contract.version,
            metrics=package.metric_contract.metrics,
            semantics={metric_ref: "不同的包级指标语义"},
        ),
        claim_contract=package.claim_contract,
        spec_payload=package.spec_payload,
    )
    left_package_root = initialize_research_package(tmp_path / "left-package")
    right_package_root = initialize_research_package(tmp_path / "right-package")
    _, _, result_store, _, result_directory, _ = _run_to_result(
        tmp_path,
        "cli.package-contract-mismatch",
        package_hash=package.package_hash,
        plan_hash=plan.plan_hash,
    )
    packages = {
        str(left_package_root): package,
        str(right_package_root): right_package,
    }
    monkeypatch.setattr(
        packages_module,
        "load_research_package",
        lambda path, **_kwargs: packages[str(path)],
    )
    monkeypatch.setattr(
        packages_module,
        "verify_package_source_provenance",
        lambda *_args, **_kwargs: {"status": "pass"},
    )

    assert main([
        "compare",
        "--package",
        str(left_package_root),
        "--right-package",
        str(right_package_root),
        "--left-result",
        str(result_directory),
        "--left-result-store",
        str(result_store),
        "--right-result",
        str(result_directory),
        "--right-result-store",
        str(result_store),
        "--json",
    ]) == 1
    failure = _payload(capsys)
    assert failure["error_code"] == "research_package_invalid"
    assert "metric 合同不同" in failure["message"]


def test_direct_compare_cli_rejects_window_mismatch_without_partial_delta(
    tmp_path,
    capsys,
) -> None:
    _, _, left_store, _, left_result, _ = _run_to_result(
        tmp_path / "left",
        "cli.direct-window-left",
    )
    _, _, right_store, _, right_result, _ = _run_to_result(
        tmp_path / "right",
        "cli.direct-window-right",
        metric_sample_start="2026-02-01",
    )

    assert main([
        "compare",
        "--left-result",
        str(left_result),
        "--left-result-store",
        str(left_store),
        "--right-result",
        str(right_result),
        "--right-result-store",
        str(right_store),
        "--json",
    ]) == 0
    comparison = _payload(capsys)["data"]["comparison"]
    assert comparison["comparable"] is False
    assert comparison["reason_codes"] == ["comparison.metric_sample_start_mismatch"]
    assert comparison["metric_comparisons"] == []


def test_structured_cli_consumers_require_result(tmp_path, capsys) -> None:
    _, _, result_root, _, result_directory, _ = _run_to_result(
        tmp_path, "cli.formal-archive-minimum"
    )
    kept_result = result_directory.with_name(f"{result_directory.name}.kept")
    result_directory.rename(kept_result)
    try:
        assert main([
            "report", "--result", str(result_directory),
            "--result-store", str(result_root), "--json",
        ]) == 1
        failure = _payload(capsys)
        assert failure["status"] == "fail"
        assert failure["error_code"] == "result_contract_invalid"
    finally:
        kept_result.rename(result_directory)


def test_json_failure_has_stable_contract(tmp_path, capsys) -> None:
    missing = tmp_path / "missing-package"
    assert main(["package", "lint", "--package", str(missing), "--json"]) == 1
    failure = _payload(capsys)
    assert failure["contract_version"] == "research-cli-result-v1"
    assert failure["error_code"] == "research_package_invalid"
    assert failure["status"] == "fail"
    assert "无法读取 package.yaml" in failure["message"]
    assert failure["data"]["execution_ready"] is False
    assert [issue["file"] for issue in failure["data"]["issues"]] == sorted(PACKAGE_FILES)
    assert all(issue["code"] == "package_yaml_invalid" for issue in failure["data"]["issues"])


def test_package_lint_reports_single_current_admission_command(
    tmp_path,
    capsys,
) -> None:
    package_root = copy_observation_package(tmp_path / "lint-package")
    assert main(["package", "lint", "--package", str(package_root), "--json"]) == 0
    lint = _payload(capsys)["data"]

    assert lint["execution_ready"] is False
    assert lint["missing_requirements"] == [
        "catalog_lock",
        "data_source",
        "output",
    ]
    assert lint["required_inputs"] == lint["missing_requirements"]
    assert "next_command" not in lint
    resources = lint["checks"]["resources"]
    assert resources["status"] == "declared"
    assert resources["basis"] == "operator_definition.resource_profile"
    assert resources["changed_research_semantics"] is False
    assert len(resources["nodes"]) > 0
    assert {node["implementation_scope"] for node in resources["nodes"]} == {"core"}
    assert resources["summary"]["max_memory_bytes"] > 0

    assert main(["package", "admit", "--package", str(package_root), "--json"]) == 1
    failure = _payload(capsys)
    assert failure["error_code"] == "plan_requirements_missing"
    assert failure["data"]["missing_requirements"] == lint["missing_requirements"]
    assert failure["data"]["required_inputs"] == lint["missing_requirements"]
    assert "next_command" not in failure["data"]


def test_report_writes_utf8_without_overwriting(tmp_path, capsys) -> None:
    _, _, result_root, _, result_directory, _ = _run_to_result(tmp_path, "cli.report-output")
    markdown_output = tmp_path / "report.md"
    argv = [
        "report", "--result", str(result_directory), "--result-store", str(result_root),
        "--output", str(markdown_output), "--format", "markdown", "--json",
    ]
    assert main(argv) == 0
    receipt = _payload(capsys)["data"]
    assert receipt["format"] == "markdown"
    assert receipt["output"] == str(markdown_output.resolve())
    assert receipt["result_id"]
    assert not any("verif" in key for key in receipt)
    original = markdown_output.read_bytes()
    assert receipt["result_id"] in original.decode("utf-8")
    assert main(argv) == 1
    assert _payload(capsys)["status"] == "fail"
    assert markdown_output.read_bytes() == original
    json_output = tmp_path / "report.json"
    assert main([
        "report", "--result", str(result_directory), "--result-store", str(result_root),
        "--output", str(json_output), "--format", "json", "--json",
    ]) == 0
    assert _payload(capsys)["data"]["format"] == "json"
    document = json.loads(json_output.read_text(encoding="utf-8"))
    assert document["contract_version"] == "research-result-report-v1"
    assert document["report"]["result_id"] == receipt["result_id"]


def test_package_init_returns_editable_draft_without_admission(tmp_path, capsys) -> None:
    package_root = tmp_path / "draft"
    assert main(["package", "init", str(package_root), "--json"]) == 0
    assert _payload(capsys)["data"]["package_path"] == str(package_root)
    assert main(["package", "lint", "--package", str(package_root), "--json"]) == 1
    failure = _payload(capsys)
    assert failure["error_code"] == "research_package_invalid"
    assert "sources/sources.yaml.sources" in failure["message"]
    assert "填写对应声明" in failure["message"]
    assert main(["package", "admit", "--package", str(package_root), "--json"]) == 1
    assert _payload(capsys)["error_code"] == "research_package_invalid"

    for relative_path in PACKAGE_FILES:
        shutil.copyfile(OBSERVATION_PACKAGE / relative_path, package_root / relative_path)
    assert main(["package", "lint", "--package", str(package_root), "--json"]) == 0
    lint = _payload(capsys)["data"]
    assert lint["checks"]["schema"]["status"] == "pass"
    assert lint["query_count"] == 1


def test_removed_package_and_runtime_compatibility_flags_are_unreachable(
    tmp_path,
    capsys,
) -> None:
    package_root = initialize_research_package(tmp_path / "flag-package")
    assert main(["package", "validate", "--package", str(package_root), "--json"]) == 2
    capsys.readouterr()
    assert main([
        "package",
        "draft-plan",
        "--package",
        str(package_root),
        "--output",
        str(tmp_path / "draft"),
        "--json",
    ]) == 2
    capsys.readouterr()
    assert main([
        "run",
        "--plan",
        str(tmp_path / "plan"),
        "--contract-fixture",
        "--json",
    ]) == 2
