from __future__ import annotations

from research_pipeline.platform.source_identity import (
    canonical_python_source_bytes,
    semantic_python_source_bytes,
)


def test_python_source_identity_ignores_platform_line_endings() -> None:
    lf_source = b'def execute() -> str:\n    return "ok"\n'
    crlf_source = lf_source.replace(b"\n", b"\r\n")

    assert canonical_python_source_bytes(lf_source) == lf_source
    assert canonical_python_source_bytes(crlf_source) == lf_source


def test_python_source_identity_preserves_code_changes() -> None:
    original = b'def execute() -> str:\n    return "ok"\n'
    changed = b'def execute() -> str:\n    return "changed"\n'

    assert canonical_python_source_bytes(original) != canonical_python_source_bytes(
        changed
    )


def test_semantic_python_source_ignores_comments_blank_lines_and_line_endings() -> None:
    base = b'def execute(x: int) -> int:\n    return x + 1\n'
    commented = (
        b'# header comment\r\n'
        b'def execute(x: int) -> int:  # inline note\r\n'
        b'\r\n'
        b'    # inside function\r\n'
        b'    return x + 1\r\n'
    )
    assert semantic_python_source_bytes(base) == semantic_python_source_bytes(commented)


def test_semantic_python_source_preserves_code_changes_and_handles_invalid_syntax() -> None:
    base = b'def execute(x: int) -> int:\n    return x + 1\n'
    changed = b'def execute(x: int) -> int:\n    return x + 2\n'
    assert semantic_python_source_bytes(base) != semantic_python_source_bytes(changed)

    invalid_crlf = b'def broken(:\r\n'
    assert semantic_python_source_bytes(invalid_crlf) == b'def broken(:\n'
