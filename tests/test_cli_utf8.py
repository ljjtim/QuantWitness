from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

from research_pipeline.cli import result as cli_result


PACKAGE_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOT = PACKAGE_ROOT / "src"
PACKAGE_TEMPLATE = PACKAGE_ROOT / "research_packages" / "_TEMPLATE"
from synthetic_catalog_fixture import synthetic_catalog_lock_root

CATALOG_LOCK = synthetic_catalog_lock_root()


class _RecordingBuffer:
    def __init__(self) -> None:
        self.content = bytearray()
        self.flush_count = 0

    def write(self, content: bytes) -> int:
        self.content.extend(content)
        return len(content)

    def flush(self) -> None:
        self.flush_count += 1


class _BufferedStdout:
    def __init__(self, buffer: _RecordingBuffer) -> None:
        self.buffer = buffer


def _run_with_legacy_windows_stdout(arguments: list[str]) -> subprocess.CompletedProcess:
    environment = os.environ.copy()
    environment.pop("PYTHONUTF8", None)
    environment.pop("PYTHONIOENCODING", None)
    python_path = [str(SOURCE_ROOT)]
    if environment.get("PYTHONPATH"):
        python_path.append(environment["PYTHONPATH"])
    environment["PYTHONPATH"] = os.pathsep.join(python_path)
    bootstrap = f"""
import os
import sys

assert "PYTHONUTF8" not in os.environ
assert "PYTHONIOENCODING" not in os.environ

class LegacyWindowsStdout:
    encoding = "gbk"
    errors = "strict"

    def __init__(self, buffer):
        self.buffer = buffer

    def write(self, text):
        self.buffer.write(text.encode(self.encoding, self.errors))
        return len(text)

    def flush(self):
        self.buffer.flush()

    def isatty(self):
        return False

sys.stdout = LegacyWindowsStdout(sys.stdout.buffer)

from research_pipeline.cli import main

raise SystemExit(main({arguments!r}))
"""
    return subprocess.run(
        (sys.executable, "-c", bootstrap),
        cwd=PACKAGE_ROOT,
        env=environment,
        capture_output=True,
        check=False,
    )


def test_machine_json_is_utf8_under_legacy_windows_stdout(tmp_path) -> None:
    cases = (
        (
            ["package", "lint", "--package", str(PACKAGE_TEMPLATE), "--json"],
            0,
            "pass",
        ),
        (
            [
                "package",
                "lint",
                "--package",
                str(tmp_path / "missing-package"),
                "--json",
            ],
            1,
            "fail",
        ),
        (["capabilities", "--format", "json"], 0, None),
        (
            [
                "catalog",
                "dataset",
                "search",
                "daily",
                "--catalog-lock",
                str(CATALOG_LOCK),
                "--format",
                "json",
            ],
            0,
            "pass",
        ),
    )

    for arguments, expected_code, expected_status in cases:
        completed = _run_with_legacy_windows_stdout(arguments)
        assert completed.returncode == expected_code, completed.stderr.decode(
            "utf-8", errors="replace"
        )
        text = completed.stdout.decode("utf-8")
        assert "\ufffd" not in text
        payload = json.loads(text)
        if expected_status is not None:
            assert payload["status"] == expected_status


def test_machine_json_writer_emits_one_utf8_line_and_flushes(monkeypatch) -> None:
    buffer = _RecordingBuffer()
    monkeypatch.setattr(cli_result.sys, "stdout", _BufferedStdout(buffer))

    cli_result.write_machine_json({"status": "失败", "code": 1})

    assert bytes(buffer.content) == (
        '{"code": 1, "status": "失败"}\n'.encode("utf-8")
    )
    assert buffer.flush_count == 1
