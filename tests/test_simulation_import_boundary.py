from __future__ import annotations

import ast
from pathlib import Path


SIMULATION_ROOT = Path(__file__).parents[1] / "src/research_pipeline/simulation"


def test_simulation_core_does_not_import_factor_panel_or_signal_private_modules() -> None:
    forbidden = (
        "research_pipeline.research.factors",
        "research_pipeline.research.cross_sectional_panel",
        "research_pipeline.research.parameter_targets",
        "research_pipeline.application.grid_",
    )
    violations = []
    for path in SIMULATION_ROOT.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                if node.module.startswith(forbidden):
                    violations.append(f"{path.name}:{node.lineno}:{node.module}")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith(forbidden):
                        violations.append(f"{path.name}:{node.lineno}:{alias.name}")
    assert violations == []


def test_simulation_constructs_orders_only_through_intent_port_or_explicit_broker() -> None:
    violations = []
    for path in SIMULATION_ROOT.glob("*.py"):
        if path.name in {"intent_port.py", "broker.py"}:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "Order"
            ):
                violations.append(f"{path.name}:{node.lineno}")
    assert violations == []
