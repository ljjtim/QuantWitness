"""准备真实 RD/RP 闭环的冻结合成请求。"""
import json
from pathlib import Path
from dai_formula_package_support import build_archived_formula_fixture


def prepare(root, repo, python):
    root, repo = Path(root), Path(repo)
    paths = build_archived_formula_fixture(root / "fixture")
    archive = root / "source-archive"
    archive.mkdir()
    correct = (paths["candidate_source"] / "compute.py").read_text(encoding="utf-8")
    wrong = correct.replace("0.5 * average + 0.5 * dispersion", "missing_candidate_value")
    assert correct != wrong
    def linux(value):
        value = str(value).replace("\\", "/")
        return "/mnt/" + value[0].lower() + value[2:]
    payload = {
        "request_id": "dai-formula-offline", "mode": "formula_reproduction",
        "base_package": str(paths["package"]), "source_archive_root": str(archive),
        "input_snapshot_manifest": str(paths["input_snapshot_manifest"]),
        "editable_source_root": str(paths["candidate_source"]), "development_scope": {"role": "development", "start": "2025-01-20", "end": "2025-02-13", "synthetic": True},
        "budget": {"outer_loops": 1, "coder_attempts": 3, "parallel": 1, "live_llm_calls": 0},
        "runtime_binding": {
            "windows_python": str(python), "windows_repo": str(repo), "linux_repo": linux(repo),
            "windows_session_root": str(root / "session"), "linux_session_root": linux(root / "session"),
            "operator_spec": str(paths["candidate_declaration"]), "catalog_lock": str(paths["catalog_lock"]),
            "extension_bundles": [str(paths["extension_bundles"][0])],
            "fixed_responses": [wrong, correct], "runtime_options": {"minute_data_root": str(paths["minute_root"]), "workers": 1},
        },
    }
    request_path = root / "request.json"
    request_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return str(request_path)
