from __future__ import annotations

import pytest

from research_pipeline.catalog import (
    CatalogReferenceError,
    FieldContract,
    TransformContract,
    build_transform_manifest,
    describe_transform,
    validate_contract_set,
    validate_transform_manifest,
    verify_transform_implementation,
)


def _plus_one(value):
    return value + 1


def _plus_two(value):
    return value + 2


def test_descriptor_manifest_and_public_verifier_form_one_way_chain():
    descriptor = describe_transform(_plus_one, transform_id="fixture.plus_one.v1", implementation_version=1, inputs=("input",), outputs=("output",))
    manifest = build_transform_manifest((descriptor,))
    assert manifest["transforms"][0]["code_hash"] == descriptor.code_hash
    verify_transform_implementation(_plus_one, descriptor)
    with pytest.raises(CatalogReferenceError, match="hash 不匹配"):
        verify_transform_implementation(_plus_two, descriptor)


def test_transform_manifest_rejects_duplicate_ids():
    descriptor = describe_transform(_plus_one, transform_id="fixture.plus_one.v1", implementation_version=1, inputs=("input",), outputs=("output",))
    with pytest.raises(CatalogReferenceError, match="ID 重复"):
        build_transform_manifest((descriptor, descriptor))


def _field(identifier: str) -> FieldContract:
    return FieldContract(
        identifier,
        f"fixture.{identifier}",
        1,
        "float64",
        "factor_score",
        "dimensionless",
        False,
        "available.fixture.v1",
        ("daily",),
        ("equity",),
    )


def _transform(identifier: str, inputs: tuple[str, ...], outputs: tuple[str, ...], *, label=False) -> TransformContract:
    return TransformContract(
        identifier,
        1,
        identifier,
        "code-hash",
        inputs,
        outputs,
        {},
        {"kind": "label", "available_after": "signal"} if label else {"kind": "feature"},
        True,
    )


def test_transform_graph_rejects_cycle_output_conflict_and_forward_label():
    fields = tuple(_field(name) for name in ("a", "b", "c"))
    with pytest.raises(CatalogReferenceError, match="依赖存在环"):
        validate_contract_set(
            (*fields, _transform("t1", ("b",), ("a",)), _transform("t2", ("a",), ("b",)))
        )
    with pytest.raises(CatalogReferenceError, match="输出字段冲突"):
        validate_contract_set(
            (*fields, _transform("t1", ("a",), ("c",)), _transform("t2", ("b",), ("c",)))
        )
    with pytest.raises(CatalogReferenceError, match="退出或结算"):
        validate_contract_set((*fields, _transform("label", ("a",), ("c",), label=True)))


def test_transform_contract_must_match_registered_descriptor():
    descriptor = describe_transform(
        _plus_one,
        transform_id="fixture.plus_one.v1",
        implementation_version=1,
        inputs=("a",),
        outputs=("b",),
    )
    contract = TransformContract(
        "transform.plus_one.v1",
        1,
        descriptor.transform_id,
        descriptor.code_hash,
        descriptor.inputs,
        descriptor.outputs,
        {},
        {"kind": "feature"},
        True,
    )
    validate_transform_manifest((contract,), (descriptor,))
    with pytest.raises(CatalogReferenceError, match="未注册实现"):
        validate_transform_manifest((contract,), ())
