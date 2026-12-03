from __future__ import annotations

import ast
from pathlib import Path

from research_pipeline.cli import main
from research_pipeline.cli.commands import COMMAND_MODULES
from research_pipeline.cli.parser import build_parser


LEGACY_COMMANDS = (
    "verify", "v2", "project", "init-study", "run-study", "validate", "data", "schema",
    "check-data", "materialize", "list-datasets", "clean-datasets", "list-runs",
    "show-run", "verify-run", "review-run", "tag-run", "export-research-board", "export-run",
)


def test_legacy_commands_are_argparse_unknown_commands() -> None:
    for command in LEGACY_COMMANDS:
        assert main([command]) == 2


def test_final_parser_rejects_sql_and_dynamic_runner_arguments() -> None:
    for argument in ("--sql", "--runner", "--module", "--entrypoint"):
        assert main(["plan", "--package", "p", "--catalog-lock", "c", "--drift-attestation", "a", "--output", "o", argument, "value"]) == 2


def test_registry_and_parser_source_have_no_legacy_handler_or_v2_import() -> None:
    source_root = Path(__file__).resolve().parents[1] / "src/research_pipeline/cli"
    command_files = (
        "commands/__init__.py",
        "commands/result_delivery.py",
        "commands/operations_lifecycle.py",
        "commands/research_package.py",
        "commands/research_plan.py",
        "commands/research_run.py",
        "commands/runtime_lifecycle.py",
        "parser.py",
        "../application/research_plan_store.py",
        "result.py",
    )
    sources = {
        name: (source_root / name).read_text(encoding="utf-8")
        for name in command_files
    }
    parser_source = sources["parser.py"]
    combined = "\n".join(sources.values())
    assert "research_pipeline.v2" not in combined
    assert "research_pipeline.projects" not in combined
    assert "research_pipeline.runners" not in combined
    assert "research_pipeline.experiments" not in combined
    assert all(command not in COMMAND_MODULES for command in LEGACY_COMMANDS)
    tree = ast.parse(parser_source)
    imports = {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    assert not any(module and module.startswith("research_pipeline.projects") for module in imports)
    assert build_parser().parse_args(["doctor"]).command == "doctor"
