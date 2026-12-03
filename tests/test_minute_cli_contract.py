from __future__ import annotations

import json
from pathlib import Path
import shutil

import pytest
import yaml

from research_pipeline.application.research_run import _write_or_verify_runtime_invocation
from research_pipeline.application.research_plan import (
    _reject_audit_query_formal_consumers,
)
from research_pipeline.cli.parser import build_parser
from research_pipeline.packages import compile_research_package, load_research_package
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry


ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "tests/fixtures/minute-cli-contract-v1.json").read_text(encoding="utf-8"))
PACKAGE = ROOT / "research_packages/references/minute_stock_session"


def _run_arguments(tmp_path: Path, mode: str, workers: int) -> list[str]:
    return [
        "run", "--plan", str(tmp_path / "plan"), "--data-db", str(tmp_path / "data.duckdb"),
        "--minute-data-root", str(tmp_path / "minute-data"),
        "--artifact-root", str(tmp_path / "artifacts"), "--handoff-out", str(tmp_path / "handoff.json"),
        "--run-root", str(tmp_path / f"run-{mode}"),
        "--result-store", str(tmp_path / f"results-{mode}"),
        "--mode", mode, "--workers", str(workers), "--root-seed", "20260717",
        "--clock", "2026-07-17T00:00:00+08:00", "--json",
    ]


def test_generic_minute_run_needs_no_external_e004_proof(tmp_path: Path) -> None:
    package = load_research_package(PACKAGE)
    plan = compile_research_package(package, admission=build_mainline_operator_registry())
    args = build_parser().parse_args(_run_arguments(tmp_path, "deterministic_serial", 1))

    assert not hasattr(args, "acceptance_proof")
    assert "reproduction" not in package.spec_payload
    assert all("e004" not in node.operator_id for node in plan.recipe.nodes)
    assert "data.minute.scan" in {node.operator_id for node in plan.recipe.nodes}


def test_minute_admit_rejects_retired_source_visibility_binding() -> None:
    with pytest.raises(SystemExit):
        build_parser().parse_args(
            [
                "package",
                "admit",
                "--package",
                "package",
                "--catalog-lock",
                "catalog-lock",
                "--data-db",
                "data.duckdb",
                "--source-visibility",
                "source=visibility.yaml",
                "--output",
                "plan",
            ]
        )


def test_minute_admit_rejects_audit_data_as_formal_research_ancestor(
    tmp_path: Path,
) -> None:
    root = Path(__file__).resolve().parents[1] / "research_packages/references"
    package = load_research_package(root / "minute_fund_index_alignment")
    _reject_audit_query_formal_consumers(package)

    poisoned_root = tmp_path / "minute_fund_index_alignment"
    shutil.copytree(root / "minute_fund_index_alignment", poisoned_root)
    spec_path = poisoned_root / "spec/research.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    benchmark = next(
        node for node in spec["graph"]["nodes"] if node["node_id"] == "benchmark_1m"
    )
    benchmark["operator_id"] = "research.features.intraday"
    spec_path.write_text(
        yaml.safe_dump(spec, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    poisoned = load_research_package(poisoned_root)
    with pytest.raises(ValueError, match="AUDIT QueryIR 只能用于数据观察"):
        _reject_audit_query_formal_consumers(poisoned)

    stock = load_research_package(root / "minute_stock_session")
    _reject_audit_query_formal_consumers(stock)


def test_formal_minute_run_records_serial_seed_workers(tmp_path: Path) -> None:
    args = build_parser().parse_args(_run_arguments(tmp_path, "deterministic_serial", 1))
    run_root = Path(args.run_root).resolve()
    _write_or_verify_runtime_invocation(run_root, args)
    invocation = json.loads((run_root / "operator-dag-invocation.json").read_text(encoding="utf-8"))
    assert invocation["mode"] == "deterministic_serial"
    assert invocation["workers"] == 1
    assert invocation["root_seed"] == 20260717
    assert invocation["clock"] == "2026-07-17T00:00:00+08:00"
    assert invocation["minute_data_root"] == str((tmp_path / "minute-data").resolve())


@pytest.mark.parametrize("mode", ["bounded_parallel", "partitioned_batch"])
def test_formal_minute_run_preserves_parallel_mode(tmp_path: Path, mode: str) -> None:
    args = build_parser().parse_args(_run_arguments(tmp_path, mode, 2))
    _write_or_verify_runtime_invocation(Path(args.run_root), args)
    invocation = json.loads((Path(args.run_root) / "operator-dag-invocation.json").read_text(encoding="utf-8"))
    assert (invocation["mode"], invocation["workers"]) == (mode, 2)
