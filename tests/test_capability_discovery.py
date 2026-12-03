from __future__ import annotations

import json
from pathlib import Path

import pytest

from research_pipeline.cli import main
from research_pipeline.operations import capabilities as capabilities_module
from research_pipeline.operations.capabilities import (
    CAPABILITY_DISCOVERY_VERSION,
    CapabilityDiscoveryError,
    discovery_payload,
    load_capability_manifest,
    render_capabilities_text,
    require_available_capability,
)


ROOT = Path(__file__).resolve().parents[1]


def test_capabilities_json_is_exact_manifest_projection(capsys) -> None:
    assert main(["capabilities", "--format", "json"]) == 0
    observed = json.loads(capsys.readouterr().out)
    manifest = json.loads(
        (ROOT / "src" / "research_pipeline" / "capabilities.json").read_text(encoding="utf-8")
    )
    assert observed == {
        "contract_version": CAPABILITY_DISCOVERY_VERSION,
        "manifest_contract_version": manifest["contract_version"],
        "states": manifest["states"],
        "capabilities": manifest["capabilities"],
    }


def test_text_and_json_are_derived_from_same_object(capsys) -> None:
    payload = discovery_payload()
    assert main(["capabilities", "--format", "text"]) == 0
    assert capsys.readouterr().out.strip() == render_capabilities_text(payload)


def test_planned_capability_is_discoverable_but_not_selectable(monkeypatch) -> None:
    assert require_available_capability("catalog.lock")["state"] == "local_only"
    planned = {"id": "example.planned", "state": "planned"}
    monkeypatch.setattr(
        capabilities_module,
        "load_capability_manifest",
        lambda: {"capabilities": [planned]},
    )
    with pytest.raises(CapabilityDiscoveryError, match="尚不可运行"):
        require_available_capability(planned["id"])


def test_mainline_capabilities_use_production_and_direct_result_delivery() -> None:
    capabilities = {
        item["id"]: item for item in load_capability_manifest()["capabilities"]
    }
    generic = capabilities["operator_graph.generic_run"]
    assert {"run", "resume", "retry-node", "inspect"} <= set(generic["commands"])
    assert "research_pipeline/src/research_pipeline/runtime/execution_service.py::RuntimeExecutionService" in generic["implementation_anchors"]
    assert "research_pipeline/src/research_pipeline/results/assembler.py::ResultAssembler" in generic["implementation_anchors"]
    assert any("invocation" in item for item in generic["required_inputs"])

    consume = capabilities["result.consume"]
    assert {"report", "compare", "export-result"} <= set(consume["commands"])
    assert "正式 Result 目录" in consume["required_inputs"]
    assert "research_pipeline/src/research_pipeline/results/delivery.py::load_result_context" in consume["implementation_anchors"]
    assert "research_pipeline/src/research_pipeline/results/delivery.py::export_result" in consume["implementation_anchors"]

    minute = capabilities["minute_line.real_data_smoke"]
    assert minute["commands"] == ["run"]
    assert any("只读" in item and "completed-bar" in item for item in minute["required_inputs"])
    for capability in (generic, consume, minute):
        payload = json.dumps(capability, ensure_ascii=False)
        for retired in ("VerificationResult", "evidence/verification_result.py", "--verification-result", "--verifier-bundle"):
            assert retired not in payload
        for anchor in capability["implementation_anchors"]:
            relative = anchor.split("::", 1)[0].removeprefix("research_pipeline/")
            assert (ROOT / relative).is_file(), anchor
