"""共享I盘上Windows路径在Linux侧冻结为同一份材料。"""
import json
from pathlib import Path
import sys
import pytest
from test_request_and_recovery import request_payload
from quantwitness_rdagent.contracts import FrozenRequest

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="验证Linux侧Windows路径映射")


@pytest.mark.parametrize("original_style", ["absolute", "relative"])
def test_windows_material_paths_and_original_plan_map_to_same_content(tmp_path, original_style):
    if not str(tmp_path).startswith("/mnt/i/"):
        pytest.skip("本验收的basetemp须位于共享I盘")
    payload = request_payload(tmp_path / "session")
    manifest = Path(payload["input_snapshot_manifest"])
    plan = manifest.parent / "plans/original.json"
    plan.parent.mkdir()
    plan.write_text('{"plan":"冻结来源"}', encoding="utf-8")
    manifest.write_text(json.dumps({"requests": {"minute": {"root": str(manifest.parent / "minute"),
        "original_plan": str(plan)}}}), encoding="utf-8")
    expected_plan = FrozenRequest.from_dict(payload)._materials()["original_plans/minute"]
    def windows(value):
        return "I:\\" + str(value)[7:].replace("/", "\\")
    archive = json.loads(manifest.read_text(encoding="utf-8"))
    archive["requests"]["minute"]["original_plan"] = windows(plan) if original_style == "absolute" else "plans\\original.json"
    manifest.write_text(json.dumps(archive), encoding="utf-8")
    for field in ("base_package", "input_snapshot_manifest", "editable_source_root"):
        payload[field] = windows(payload[field])
    for field in ("operator_spec", "catalog_lock"):
        payload["runtime_binding"][field] = windows(payload["runtime_binding"][field])
    request = FrozenRequest.from_dict(payload)
    request.freeze()
    assert request._materials()["original_plans/minute"] == expected_plan
    assert request._materials()["catalog/CURRENT"] == "version\n"
    plan.write_text('{"plan":"变更"}', encoding="utf-8")
    with pytest.raises(ValueError, match="已改变"):
        request.freeze()
