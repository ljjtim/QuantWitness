from __future__ import annotations

from research_pipeline.runtime import build_production_registry


def test_retired_project_capabilities_are_not_registered_in_production_registry() -> None:
    registry = build_production_registry()

    assert registry.providers_for("research.factor.v1") == ()
    assert registry.providers_for("research.statistics.v1") == ()
