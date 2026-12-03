from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import shutil

import pytest

from research_pipeline.catalog import CompiledCatalog, DuckDBSourceInspector
from research_pipeline.cli import main
from tools.ai_gate import (
    GateIAError,
    GateIAProtocol,
    run_deterministic_black_box_trial,
    score_gate_ia_trials,
    subprocess_command_runner,
)
from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
)


ROOT = Path(__file__).resolve().parents[1]
from synthetic_catalog_fixture import synthetic_catalog_lock_root

DEFAULT_LOCK = synthetic_catalog_lock_root()


def _run_json(capsys, *arguments: str) -> dict[str, object]:
    assert main([*arguments, "--format", "json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["contract_version"] == "research-cli-result-v1"
    assert payload["status"] == "pass"
    return payload["data"]


def _cross_answers() -> dict[str, object]:
    return {
        "research_id": "hidden.cross.case",
        "display_name": "陌生横截面研究",
        "local_market": "cn_stock",
        "dataset_id": "cn_equity.daily_bar",
        "dataset_version": 1,
        "instruments": [f"{value:06d}.XSHE" for value in range(1, 26)],
        "start_date": "2024-01-02",
        "end_date": "2024-03-01",
        "as_of": "2024-03-02",
        "fixed_clock": "2026-08-02T00:00:00+08:00",
        "root_seed": 11,
        "source_title": "陌生研究声明",
        "source_url": "https://example.com/method",
        "asset_profile": "cn_equity_daily",
        "quantiles": 5,
        "minimum_cross_section": 20,
        "winsor_lower": 0.01,
        "winsor_upper": 0.99,
        "hac_lag": 1,
    }


def test_operator_and_artifact_discovery_are_exact_registry_projections(capsys) -> None:
    manifest = build_mainline_operator_manifest()
    listed = _run_json(capsys, "operator", "list")
    assert listed["source_identity"] == manifest.manifest_hash
    assert [
        (item["operator_id"], item["operator_version"]) for item in listed["items"]
    ] == [(item.name, item.version) for item in manifest.definitions]
    assert all(item["availability_state"] == "local_only" for item in listed["items"])
    assert not any(item["sealed"] for item in listed["items"])
    assert listed["contract_version"] == "research-machine-discovery-v2"
    assert {item["mainline_classification"] for item in listed["items"]} == {
        "builtin",
    }
    assert all("promotion_status" in item for item in listed["items"])

    described = _run_json(
        capsys,
        "operator",
        "describe",
        "data.minute.scan",
    )
    definition = manifest.require_operator("data.minute.scan", "1.0.0")
    assert described["items"][0]["operator_spec"] == definition.operator_spec.to_dict()
    assert described["items"][0]["mainline_classification"] == "builtin"
    artifact = _run_json(
        capsys,
        "artifact",
        "describe",
        "data.minute-bars.1m.v1",
    )["items"][0]
    assert any(
        producer["operator_id"] == "data.minute.scan"
        for producer in artifact["producers"]
    )
    assert (
        artifact["schema"]["time_semantics_source"]
        == "producer_operator.pit_capabilities"
    )


def test_catalog_search_exposes_units_time_semantics_and_versions(capsys) -> None:
    fields = _run_json(
        capsys,
        "catalog", "field", "search", "equity daily close",
        "--catalog-lock", str(DEFAULT_LOCK),
    )
    close = next(
        item for item in fields["items"] if item["field_id"] == "fld_equity_daily_close"
    )
    assert close["unit"] == "CNY"
    assert close["availability_policy"] == "available.daily.v1"
    assert close["field_version"] == 1
    assert close["data_type"] == "float64"
    assert "bindings" not in close
    context = fields["catalog_context"]
    assert Path(context["lock_reference"]) == DEFAULT_LOCK.resolve()
    assert (Path(context["lock_reference"]) / "CURRENT").is_file()
    assert context["catalog_hash"] == fields["source_identity"]
    assert (
        context["compile_id"]
        == CompiledCatalog.load(DEFAULT_LOCK).payload["compile_id"]
    )
    assert any(
        item["source_profile"] == "source"
        and item["environment"] == "prod"
        and item["cli_option"] == "--data-db"
        for item in context["source_profiles"]
    )
    assert any(
        f'--catalog-lock "{DEFAULT_LOCK.resolve()}"' in command
        for command in fields["next_commands"]
    )


def test_catalog_dataset_search_hands_off_current_binding_and_admit_command(
    capsys,
) -> None:
    payload = _run_json(
        capsys,
        "catalog", "dataset", "search", "etf daily",
        "--catalog-lock", str(DEFAULT_LOCK),
    )
    dataset = next(
        item for item in payload["items"] if item["dataset_id"] == "cn_etf.daily_bar"
    )
    assert dataset["dataset_version"] == 1
    assert dataset["bindings"] == [
        {
            "binding_id": "cn_etf.daily_bar.local.v1",
            "binding_version": 1,
            "dataset_id": "cn_etf.daily_bar",
            "dataset_version": 1,
            "source_profile": "source",
            "environment": "prod",
            "object_name": "fund_price",
            "status": "approved",
        }
    ]
    admit = next(
        command for command in payload["next_commands"] if " package admit " in command
    )
    assert f'--catalog-lock "{DEFAULT_LOCK.resolve()}"' in admit
    assert "--data-db <source:prod只读DuckDB>" in admit
    assert "--source-db" not in admit


def test_catalog_search_explicit_lock_and_multiple_source_profiles(
    capsys,
    tmp_path,
) -> None:
    explicit_lock = tmp_path / "catalog-lock"
    shutil.copytree(DEFAULT_LOCK, explicit_lock)
    payload = _run_json(
        capsys,
        "catalog",
        "dataset",
        "search",
        "futures",
        "--catalog-lock",
        str(explicit_lock),
    )
    assert Path(payload["catalog_context"]["lock_reference"]) == explicit_lock.resolve()
    bindings = [
        binding for item in payload["items"] for binding in item.get("bindings", ())
    ]
    assert {binding["source_profile"] for binding in bindings} >= {
        "source",
        "rq",
        "exchange_snapshot",
    }
    admit = next(
        command for command in payload["next_commands"] if " package admit " in command
    )
    assert "--data-db <source:prod只读DuckDB>" in admit
    assert '--source-db "rq=<rq:prod只读DuckDB>"' in admit
    assert (
        '--source-db "exchange_snapshot=<exchange_snapshot:approved_archive只读DuckDB>"'
        in admit
    )


def test_catalog_search_does_not_open_research_database(capsys, monkeypatch) -> None:
    def reject_database_open(*_args, **_kwargs):
        raise AssertionError("catalog search 不得观察研究数据库")

    monkeypatch.setattr(
        DuckDBSourceInspector,
        "observe_current_schema",
        reject_database_open,
    )
    payload = _run_json(
        capsys,
        "catalog", "dataset", "search", "etf daily",
        "--catalog-lock", str(DEFAULT_LOCK),
    )
    assert payload["items"]


def test_catalog_search_rejects_missing_explicit_lock(capsys, tmp_path) -> None:
    missing = tmp_path / "missing-lock"
    assert (
        main(
            [
                "catalog",
                "dataset",
                "search",
                "daily",
                "--catalog-lock",
                str(missing),
                "--format",
                "json",
            ]
        )
        == 1
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "fail"
    assert payload["error_code"] == "io_error"
    assert payload["data"] is None


def test_package_lint_is_the_single_deterministic_compiler_projection(capsys) -> None:
    package = ROOT / "research_packages" / "_TEMPLATE"
    assert main(["package", "lint", "--package", str(package), "--json"]) == 0
    first = json.loads(capsys.readouterr().out)["data"]
    assert main(["package", "lint", "--package", str(package), "--json"]) == 0
    second = json.loads(capsys.readouterr().out)["data"]
    assert first == second
    assert first["missing_requirements"] == [
        "catalog_lock",
        "data_source",
        "output",
    ]
    assert first["checks"]["operators"]["status"] == "pass"
    assert first["checks"]["metrics"]["status"] == "pass"
    assert first["execution_ready"] is False


def test_unknown_discovery_id_has_stable_failure_and_executable_next_step(
    capsys,
) -> None:
    assert (
        main(
            [
                "operator",
                "describe",
                "unknown.operator",
                "--format",
                "json",
            ]
        )
        == 1
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["error_code"] == "discovery_not_found"
    assert payload["data"] == {
        "contract_version": "research-machine-discovery-failure-v1",
        "code": "discovery_not_found",
        "missing_requirements": ["registered_operator_id"],
        "next_commands": [
            "python -m research_pipeline operator list --format json",
        ],
    }


def test_gate_ia_protocol_rejects_invalid_numeric_thresholds() -> None:
    protocol = GateIAProtocol.load_default()
    payload = dict(protocol.payload)
    payload["acceptance"] = {
        **payload["acceptance"],
        "minimum_success_rate": 1.01,
    }
    with pytest.raises(GateIAError, match="minimum_success_rate"):
        GateIAProtocol.from_dict(payload)

    tampered_payload = {
        **protocol.payload,
        "budget": {**protocol.payload["budget"], "max_turns": 99},
    }
    tampered = GateIAProtocol(tampered_payload, protocol.protocol_hash)
    with pytest.raises(GateIAError, match="内容与身份不一致"):
        score_gate_ia_trials((), protocol=tampered)


def test_gate_ia_three_public_cli_trials_pass_without_internal_ids(tmp_path) -> None:
    catalog_lock = tmp_path / "catalog-lock"
    shutil.copytree(DEFAULT_LOCK, catalog_lock)
    trials = tuple(
        run_deterministic_black_box_trial(
            trial_id=f"unknown-id-trial-{index}",
            output_root=tmp_path,
            catalog_lock=catalog_lock,
        )
        for index in range(1, 4)
    )

    assert all(not trial.initial_internal_ids for trial in trials)
    assert all(trial.events for trial in trials)
    score = score_gate_ia_trials(trials)
    assert score["trial_count"] == 3
    assert score["success_rate"] == 1.0
    assert score["mean_step_score"] == 1.0
    assert score["passed"] is True
    assert all(not item["missing_events"] for item in score["trials"])
    mismatched = replace(
        trials[0],
        events=tuple(
            replace(event, command=("package", "lint", "--package", str(tmp_path / "other"), "--json"))
            if event.command[:2] == ("package", "lint") else event
            for event in trials[0].events
        ),
    )
    assert "package_draft_diagnosed" in score_gate_ia_trials((mismatched,))["trials"][0]["missing_events"]
    with pytest.raises(GateIAError, match="trial_id 重复"):
        score_gate_ia_trials((trials[0], trials[0], trials[0]))


@pytest.mark.parametrize("damage", ("missing_file", "invalid_sources"))
def test_gate_ia_checks_the_generated_package_and_rejects_scaffold_damage(
    tmp_path, damage,
) -> None:
    catalog_lock = tmp_path / "catalog-lock"
    shutil.copytree(DEFAULT_LOCK, catalog_lock)

    def damaging_runner(arguments):
        result = subprocess_command_runner(arguments)
        if tuple(arguments[:2]) == ("package", "init") and result[0] == 0:
            output = Path(arguments[2])
            if damage == "missing_file":
                (output / "package.yaml").unlink()
            else:
                (output / "sources/sources.yaml").write_text(
                    "sources: broken\n", encoding="utf-8"
                )
        return result

    trial = run_deterministic_black_box_trial(
        trial_id="damaged-generated-package",
        output_root=tmp_path,
        catalog_lock=catalog_lock,
        runner=damaging_runner,
    )
    score = score_gate_ia_trials((trial,))
    lint_event = next(
        event for event in trial.events if event.command[:2] == ("package", "lint")
    )
    assert str(tmp_path / "damaged-generated-package-package") in lint_event.command
    assert lint_event.exit_code != 0
    issues = json.loads(lint_event.stdout).get("data", {}).get("issues", ())
    if damage == "missing_file":
        assert any(item.get("file") == "package.yaml" and item.get("code") == "package_yaml_invalid" for item in issues)
    else:
        assert not any(
            item.get("file") == "sources/sources.yaml"
            and item.get("field") == "sources"
            and item.get("message") == "sources/sources.yaml.sources 必须是非空列表；请填写对应声明后重新运行 package lint"
            for item in issues
        )
    assert score["trials"][0]["passed"] is False
