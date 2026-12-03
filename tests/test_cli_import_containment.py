from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[2]
SOURCE_ROOT = ROOT / "research_pipeline" / "src"
TEMPLATE = ROOT / "research_pipeline" / "research_packages" / "_TEMPLATE"
PROBE = r"""
import json
import sys

from research_pipeline.cli import main

exit_code = main(sys.argv[1:])
sys.stderr.write("\n__IMPORTS__=" + json.dumps(sorted(sys.modules)) + "\n")
raise SystemExit(exit_code)
"""


def _run_probe(arguments: tuple[str, ...]) -> tuple[dict[str, object], set[str]]:
    environment = os.environ.copy()
    environment["PYTHONUTF8"] = "1"
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(SOURCE_ROOT), environment.get("PYTHONPATH", ""))
    ).rstrip(os.pathsep)
    completed = subprocess.run(
        (sys.executable, "-c", PROBE, *arguments),
        cwd=ROOT,
        env=environment,
        capture_output=True,
        check=False,
    )
    stdout = completed.stdout.decode("utf-8")
    stderr = completed.stderr.decode("utf-8")
    assert completed.returncode == 0, (stdout, stderr)
    marker = "__IMPORTS__="
    imported = set(json.loads(stderr.rsplit(marker, 1)[1].strip()))
    return json.loads(stdout), imported


def _matches(imported: set[str], forbidden: str) -> bool:
    return forbidden in imported or any(
        name.startswith(f"{forbidden}.") for name in imported
    )


@pytest.mark.parametrize(
    ("arguments", "forbidden"),
    (
        (
            ("capabilities", "--format", "json"),
            (
                "duckdb",
                "numpy",
                "pandas",
                "pyarrow",
                "research_pipeline.data_plane",
                "research_pipeline.operations.doctor",
                "research_pipeline.research",
                "research_pipeline.runtime",

            ),
        ),
        (
            ("recipe", "list", "--format", "json"),
            (
                "duckdb",
                "numpy",
                "pandas",
                "pyarrow",
                "research_pipeline.data_plane",
                "research_pipeline.operations.doctor",
                "research_pipeline.research",
                "research_pipeline.runtime",

            ),
        ),
        (
            ("package", "lint", "--package", str(TEMPLATE), "--json"),
            (
                "duckdb",
                "numpy",
                "pandas",
                "pyarrow",
                "research_pipeline.operations.doctor",
                "research_pipeline.research.factors.operator_adapter",
                "research_pipeline.runtime.execution_service",
                "research_pipeline.runtime.adapters.minute_simulation",

            ),
        ),
    ),
)
def test_light_cli_does_not_load_unrelated_execution_modules(
    arguments: tuple[str, ...],
    forbidden: tuple[str, ...],
) -> None:
    payload, imported = _run_probe(arguments)

    assert payload
    assert [name for name in forbidden if _matches(imported, name)] == []
