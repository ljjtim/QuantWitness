from __future__ import annotations

import ast
from pathlib import Path

from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
)


ROOT = Path(__file__).resolve().parents[1]
CORE = ROOT / "src/research_pipeline"


def test_core_python_does_not_embed_dai_zhu_er_jiu_request_identity() -> None:
    project_markers = ("dai_zhu_er_jiu", "dai-zhu-er-jiu", "待著而救")
    request_ids = {
        "raw_stock_minute",
        "equity_daily",
        "instrument_master",
        "st_status",
    }
    hits: list[str] = []
    for path in CORE.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
            ):
                continue
            value = node.value.casefold()
            if (
                any(marker.casefold() in value for marker in project_markers)
                or value in request_ids
            ):
                hits.append(
                    f"{path.relative_to(CORE)}:{node.lineno}:{node.value}"
                )
    assert hits == []


def test_core_python_does_not_embed_reference_project_identity() -> None:
    forbidden = (
        "AG2406",
        "c3.frozen",
        "reference.c1",
        "reference.c2",
        "reference.c3",
        "reference.c4",
        "e004",
        "research.signals.futures-momentum@1.0.0",
        "finance.futures.quantity-targets@1.0.0",
        "finance.futures.order-intents@1.0.0",
        "finance.simulation.futures-daily-event@2.0.0",
        "finance.simulation.futures-daily-event@3.0.0",
    )
    hits: list[str] = []
    for path in CORE.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            if token.lower() in text.lower():
                hits.append(f"{path.relative_to(CORE)}:{token}")
    assert hits == []


def test_fixed_contract_futures_operator_versions_are_retired() -> None:
    manifest = build_mainline_operator_manifest()
    implementations = {
        item.implementation_ref.implementation_id for item in manifest.definitions
    }
    assert {
        "research.signals.futures-momentum.v1",
        "finance.futures.quantity-targets.v1",
        "finance.futures.order-intents.v1",
        "finance.simulation.futures-daily-event.v2",
        "finance.simulation.futures-daily-event.v3",
    }.isdisjoint(implementations)
