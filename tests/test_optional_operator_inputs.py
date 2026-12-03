"""可选输入只放宽绑定存在性，保留必需输入和类型检查。"""
import pytest

from research_pipeline.extensions import (
    ExtensionError,
    InputBinding, OperatorGraphRecipe, OperatorNodeRecipe, OperatorSpec,
    PortSpec, RegisteredOperatorBinding, TrustedOperatorRegistry,
)
from research_pipeline.platform.operator_contracts import OperatorContractError


def _spec(name, inputs=(), outputs=None):
    return OperatorSpec.build(
        operator_id=name, operator_version="1.0.0", input_ports=inputs,
        output_ports=outputs or (PortSpec("rows", "research.rows.v1"),),
        parameters=(), strategy_roles=(),
        resource_profile={"memory_bytes": 1024, "cpu_slots": 1,
                          "temp_bytes": 1024, "wall_seconds": 30},
        determinism_mode="deterministic", seed_policy="none",
        code_hash="a" * 64, pit_capabilities=("pit.as_of.v1",),
    )


def _admit(ports, *, optional_type="research.rows.v1"):
    specs = (_spec("source"), _spec("consumer", (
        PortSpec("required", "research.rows.v1"),
        PortSpec("optional", optional_type, required=False),
    )))
    registry = TrustedOperatorRegistry(
        operators=specs, strategies=(), bindings=tuple(
            RegisteredOperatorBinding(s.operator_id, s.operator_version, s.code_hash, object())
            for s in specs),
    )
    nodes = (OperatorNodeRecipe("source", "source", "1.0.0", (), {}, ()),
             OperatorNodeRecipe("consumer", "consumer", "1.0.0",
                tuple(sorted((InputBinding(p, "source", "rows") for p in ports),
                             key=lambda b: b.input_port)), {}, ()))
    return registry.admit(OperatorGraphRecipe.build(graph_id="optional", nodes=nodes))


@pytest.mark.parametrize("present", [("required",), ("required", "optional")])
def test_optional_input_can_be_omitted_or_bound(present):
    assert _admit(present)


@pytest.mark.parametrize("ports", [(), ("optional",), ("required", "unknown")])
def test_optional_input_does_not_relax_required_or_unknown_ports(ports):
    with pytest.raises(ExtensionError, match="输入端口不匹配"):
        _admit(ports)


def test_bound_optional_input_still_requires_matching_artifact_type():
    with pytest.raises(ExtensionError, match="artifact type 不闭合"):
        _admit(("required", "optional"), optional_type="research.other.v1")


def test_optional_port_roundtrip_and_identity():
    optional = PortSpec("extra", "research.rows.v1", required=False)
    assert PortSpec.from_dict(optional.to_dict()) == optional
    assert PortSpec("extra", "research.rows.v1").to_dict() == {
        "port": "extra", "artifact_type": "research.rows.v1"}
    assert _spec("consumer", (optional,)).spec_hash != _spec(
        "consumer", (PortSpec("extra", "research.rows.v1"),)).spec_hash
    with pytest.raises(OperatorContractError, match="布尔"):
        PortSpec.from_dict({"port": "extra", "artifact_type": "research.rows.v1", "required": 0})
    with pytest.raises(OperatorContractError, match="必需端口"):
        _spec("source", outputs=(optional,))
