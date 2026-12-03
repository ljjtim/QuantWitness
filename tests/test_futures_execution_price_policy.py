"""期货审计模式由项目声明。"""
from pathlib import Path

import pytest
import yaml

from research_pipeline.extensions import ExtensionError
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest


REFERENCE_PACKAGE = (
    Path(__file__).parents[1] / "research_packages" / "references" / "c4_ag2406_futures"
)


def test_futures_audit_modes_remain_project_declared_after_core_retirement() -> None:
    with pytest.raises(ExtensionError, match="未注册"):
        build_mainline_operator_manifest().require_operator(
            "data.futures.daily-audit",
            "1.0.0",
        )

    package = yaml.safe_load(
        (REFERENCE_PACKAGE / "spec/research.yaml").read_text(encoding="utf-8")
    )
    audit = next(item for item in package["graph"]["nodes"] if item["node_id"] == "audit")
    assert audit["parameters"]["audit_mode"] == "observation"
