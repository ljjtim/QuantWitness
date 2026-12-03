from __future__ import annotations

import pytest

from research_pipeline.runtime import (
    ArtifactRef,
    CheckpointExpectation,
    CheckpointManifest,
    RuntimeIntegrityError,
)


def test_checkpoint_manifest_round_trip_and_parent_validation() -> None:
    parent = ArtifactRef("input", "x.v1", "key", "hash")
    output = ArtifactRef("output", "y.v1", "a" * 64, "content")
    manifest = CheckpointManifest(
        "a" * 64,
        "attempt",
        (parent,),
        {"output": output},
        "impl",
        "b" * 64,
        "c" * 64,
        "d" * 64,
        "e" * 64,
        "f" * 64,
        1,
        "2026-07-13T00:00:00+00:00",
        None,
        7,
        "0" * 64,
    )
    assert CheckpointManifest.from_dict(manifest.to_dict()) == manifest
    invalid_outputs = manifest.to_dict()
    invalid_outputs["outputs"] = []
    with pytest.raises(RuntimeIntegrityError, match="outputs"):
        CheckpointManifest.from_dict(invalid_outputs)
    with pytest.raises(RuntimeIntegrityError, match="当前预期"):
        manifest.require_expectation(CheckpointExpectation(
            "a" * 64,
            (ArtifactRef("other", "x.v1", "key", "hash"),),
            "impl",
            "b" * 64,
            "c" * 64,
            "d" * 64,
        ))
