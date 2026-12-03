from __future__ import annotations

from pathlib import Path

from research_pipeline.operations import run_research_doctor
from test_generic_lifecycle import _run_to_result


def _tree_state(root: Path):
    return tuple(sorted((path.relative_to(root).as_posix(), path.stat().st_size, path.stat().st_mtime_ns) for path in root.rglob("*") if path.is_file()))


def test_doctor_is_read_only_and_explains_current_runtime(tmp_path) -> None:
    _, run_root, _, _, _, _ = _run_to_result(tmp_path, "doctor.current")
    before = _tree_state(tmp_path)
    report = run_research_doctor(run_roots=(run_root,))
    after = _tree_state(tmp_path)
    assert report.status == "pass"
    assert before == after
    assert {item.code for item in report.findings} == {"doctor.runtime_valid"}


def test_doctor_reports_tampered_current_run_without_repair(tmp_path) -> None:
    _, run_root, _, _, _, _ = _run_to_result(tmp_path, "doctor.tampered")
    record_path = run_root / "operator-dag-run.json"
    payload = record_path.read_text(encoding="utf-8")
    record_path.write_text(
        payload.replace('"run_id":"', '"run_id":"tampered-'),
        encoding="utf-8",
    )
    report = run_research_doctor(run_roots=(run_root,))
    assert report.status == "fail"
    assert report.findings[0].next_action
