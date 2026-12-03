from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import sys
from zipfile import ZipFile

import pytest


ROOT = Path(__file__).resolve().parents[1]


def _prepare_minimal_release_project(tmp_path: Path) -> Path:
    (tmp_path / "pyproject.toml").write_text(
        "[project]\nname='quantwitness'\nversion='1.0.0'\n",
        encoding="utf-8",
    )
    package = tmp_path / "src" / "research_pipeline"
    factor_contracts = tmp_path / "src" / "factor_contracts"
    factor_contracts.mkdir(parents=True)
    (factor_contracts / "__init__.py").write_bytes(b"")
    package.mkdir(parents=True)
    return package


def _write_minimal_factor_contracts(archive: ZipFile) -> None:
    archive.writestr("factor_contracts/__init__.py", "")


def _load_tool(name: str):
    path = ROOT / "tools" / f"{name}.py"
    tools_root = str(ROOT / "tools")
    if tools_root not in sys.path:
        sys.path.insert(0, tools_root)
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_gate_c_window_and_metric_acceptance(tmp_path: Path) -> None:
    tool = _load_tool("build_gate_c_evidence")
    plan = {
        "requests": [
            {"request_id": "study", "query": {
                "dataset_id": "real.daily", "time_range": {
                    "start": "2024-01-01", "end": "2024-01-31",
                },
            }},
            {"request_id": "reference", "query": {
                "dataset_id": "reference.master", "time_range": {
                    "start": "2010-01-01", "end": "2024-01-31",
                },
            }},
        ],
    }
    windows = tool._request_windows(plan, 60, {"study"})
    assert [item["study_window"] for item in windows] == [True, False]

    from types import SimpleNamespace

    expected = {"metric_ref": "project.example.return@1.0.0", "value": 0.02,
                "unit": "decimal_return", "sample_size": 2}
    metric = SimpleNamespace(**expected)
    metric.to_dict = lambda: dict(expected)
    accepted = tool._numeric_acceptance({"expected_metrics": [expected]}, (metric,))
    assert accepted[0]["absolute_error"] == 0
    assert accepted[0]["expected_value"] == 0.02
    with pytest.raises(ValueError, match="数值与预期不一致"):
        tool._numeric_acceptance({"expected_metrics": [{**expected, "value": 0.03}]}, (metric,))


def test_release_gate_protocol_keeps_recovery_finance_and_result_tamper() -> None:
    payload = json.loads(
        (ROOT / "release" / "gate-test-protocol.json").read_text(encoding="utf-8")
    )
    gates = payload["gates"]
    assert tuple(gates) == ("gate-d", "gate-f", "gate-l")
    assert (
        "tests/test_runtime_operator_dag.py::test_operator_dag_resume_reconciles_committed_running_attempt"
        in gates["gate-d"]["selectors"]
    )
    assert "tests/test_corporate_actions.py" in gates["gate-f"]["selectors"]
    assert "tests/test_lean_futures_results.py" in gates["gate-f"]["selectors"]
    assert gates["gate-l"]["prerequisite_gate"] == "gate-c"
    assert "tests/test_result_bundle.py::test_result_bundle_rejects_rehashed_table_manifest_drift" in gates["gate-l"]["selectors"]


def test_wheel_source_inventory_rejects_stale_missing_and_changed_package_files(
    tmp_path: Path,
) -> None:
    tool = _load_tool("wheel_source_inventory")
    package = _prepare_minimal_release_project(tmp_path)
    runtime = package / "runtime"
    runtime.mkdir()
    (package / "__init__.py").write_bytes(b"")
    (runtime / "current.py").write_bytes(b"VALUE = 1\n")
    (package / "capabilities.json").write_bytes(b'{"status":"local_only"}\n')

    def wheel_path(case: str) -> Path:
        root = tmp_path / case
        root.mkdir()
        return root / "quantwitness-1.0.0-py3-none-any.whl"

    valid = wheel_path("valid")
    with ZipFile(valid, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("research_pipeline/runtime/current.py", "VALUE = 1\n")
        archive.writestr("research_pipeline/capabilities.json", '{"status":"local_only"}\n')
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "Name: quantwitness\n")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "Wheel-Version: 1.0\n")
        archive.writestr("quantwitness-1.0.0.dist-info/RECORD", "")
    result = tool.verify_wheel_source_inventory(project=tmp_path, wheel=valid)
    assert result["status"] == "pass"
    assert result["python_file_count"] == 3
    assert result["package_data_file_count"] == 1

    stale = wheel_path("stale")
    with ZipFile(stale, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("research_pipeline/runtime/current.py", "VALUE = 1\n")
        archive.writestr("research_pipeline/capabilities.json", '{"status":"local_only"}\n')
        archive.writestr("research_pipeline/runtime/deleted.py", "VALUE = 0\n")
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "")
        archive.writestr("quantwitness-1.0.0.dist-info/RECORD", "")
    with pytest.raises(ValueError, match="幽灵包文件.*deleted.py"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=stale)

    missing = wheel_path("missing")
    with ZipFile(missing, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("research_pipeline/runtime/current.py", "VALUE = 1\n")
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "")
        archive.writestr("quantwitness-1.0.0.dist-info/RECORD", "")
    with pytest.raises(ValueError, match="缺少源码包文件.*capabilities.json"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=missing)

    outdated = wheel_path("outdated")
    with ZipFile(outdated, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("research_pipeline/runtime/current.py", "VALUE = 0\n")
        archive.writestr("research_pipeline/capabilities.json", '{"status":"local_only"}\n')
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "")
        archive.writestr("quantwitness-1.0.0.dist-info/RECORD", "")
    with pytest.raises(ValueError, match="包文件字节与源码不一致.*current.py"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=outdated)


def test_wheel_source_inventory_rejects_runtime_artifacts_and_local_paths(
    tmp_path: Path,
) -> None:
    tool = _load_tool("wheel_source_inventory")
    package = _prepare_minimal_release_project(tmp_path)
    (package / "__init__.py").write_bytes(b"")

    runtime_root = tmp_path / "runtime-artifact"
    runtime_root.mkdir()
    runtime_artifact = runtime_root / "quantwitness-1.0.0-py3-none-any.whl"
    with ZipFile(runtime_artifact, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("research_pipeline/data.duckdb", b"not-a-database")
    with pytest.raises(ValueError, match="禁止的运行产物"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=runtime_artifact)

    local_root = tmp_path / "local-path"
    local_root.mkdir()
    local_path = local_root / "quantwitness-1.0.0-py3-none-any.whl"
    with ZipFile(local_path, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr(
            "research_pipeline/__init__.py",
            f'BUILD_ROOT = r"{tmp_path}"\n',
        )
    with pytest.raises(ValueError, match="本机构建路径"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=local_path)


def test_wheel_source_inventory_requires_exact_dist_info(tmp_path: Path) -> None:
    tool = _load_tool("wheel_source_inventory")
    package = _prepare_minimal_release_project(tmp_path)
    (package / "__init__.py").write_bytes(b"")

    wheel = tmp_path / "quantwitness-1.0.0-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "")
    with pytest.raises(ValueError, match="缺少必要 dist-info.*RECORD"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=wheel)

    foreign = tmp_path / "quantwitness-1.0.1-py3-none-any.whl"
    with ZipFile(foreign, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "")
        archive.writestr("quantwitness-1.0.0.dist-info/RECORD", "")
    with pytest.raises(ValueError, match="非正式包文件"):
        tool.verify_wheel_source_inventory(project=tmp_path, wheel=foreign)

    licensed = tmp_path / "licensed" / "quantwitness-1.0.0-py3-none-any.whl"
    licensed.parent.mkdir()
    with ZipFile(licensed, "w") as archive:
        _write_minimal_factor_contracts(archive)
        archive.writestr("research_pipeline/__init__.py", "")
        archive.writestr("quantwitness-1.0.0.dist-info/METADATA", "")
        archive.writestr("quantwitness-1.0.0.dist-info/WHEEL", "")
        archive.writestr("quantwitness-1.0.0.dist-info/RECORD", "")
        archive.writestr(
            "quantwitness-1.0.0.dist-info/licenses/LICENSE",
            "placeholder",
        )
    result = tool.verify_wheel_source_inventory(project=tmp_path, wheel=licensed)
    assert result["status"] == "pass"


def _clean_wheel_receipt_fixture(tmp_path: Path, version: str = "1.1.0"):
    tool = _load_tool("clean_wheel_receipt")
    tmp_path.mkdir(parents=True, exist_ok=True)
    wheel = tmp_path / f"quantwitness-{version}-py3-none-any.whl"
    lock = tmp_path / "dependency-lock.json"
    with ZipFile(wheel, "w") as archive:
        archive.writestr(
            f"quantwitness-{version}.dist-info/METADATA",
            f"Metadata-Version: 2.1\nName: quantwitness\nVersion: {version}\n",
        )
    lock.write_bytes(b"lock")
    command_ids = set(tool._BASE_COMMAND_IDS)
    commands = []
    for command_id in sorted(command_ids):
        expected = "failure" if command_id in {"package.lint", "operator.unknown-id"} else "success"
        commands.append({
            "command_id": command_id,
            "argument_hash": "1" * 64,
            "expected": expected,
            "exit_code": 1 if expected == "failure" else 0,
            "expectation_met": True,
            "stdout_sha256": "2" * 64,
            "stderr_sha256": "3" * 64,
            "wall_milliseconds": 1,
        })
    payload = {
        "contract_version": tool.CLEAN_WHEEL_RECEIPT_VERSION,
        "status": "pass",
        "wheel_name": wheel.name,
        "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
        "dependency_lock_sha256": hashlib.sha256(lock.read_bytes()).hexdigest(),
        "environment": {"python": "3.10.8", "cache_tag": "cpython-310", "platform": "windows"},
        "installed_version": f"QuantWitness {version}",
        "inventory": {
            "status": "pass",
            "package_file_count": 10,
            "python_file_count": 8,
            "package_data_file_count": 2,
            "inventory_sha256": "4" * 64,
        },
        "capabilities_sha256": "5" * 64,
        "package_data_probe_sha256": "6" * 64,
        "operator_list_sha256": "7" * 64,
        "validated_capability_ids": list(tool.VALIDATED_CAPABILITY_IDS),
        "commands": commands,
        "source_tree_on_pythonpath_during_installed_checks": False,
        "database_access": "none",
        "network_access": "none",
    }
    receipt = tmp_path / "receipt.json"
    receipt.write_text(json.dumps({
        "payload": payload,
        "receipt_payload_sha256": tool._canonical_hash(payload),
    }), encoding="utf-8")
    return tool, receipt, wheel, lock


def test_clean_wheel_receipt_verifier_binds_inputs_commands_and_capabilities(
    tmp_path: Path,
) -> None:
    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path)
    result = tool.verify_clean_wheel_receipt(
        receipt,
        wheel=wheel,
        dependency_lock=lock,
    )
    assert result["status"] == "pass"
    assert result["validated_capability_ids"] == list(tool.VALIDATED_CAPABILITY_IDS)

    payload = json.loads(receipt.read_text(encoding="utf-8"))
    payload["payload"]["commands"] = payload["payload"]["commands"][:-1]
    payload["receipt_payload_sha256"] = tool._canonical_hash(payload["payload"])
    receipt.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="命令闭包不精确"):
        tool.verify_clean_wheel_receipt(
            receipt,
            wheel=wheel,
            dependency_lock=lock,
        )


def test_clean_wheel_receipt_verifier_rejects_extra_command_and_wrong_policy(
    tmp_path: Path,
) -> None:
    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path)
    document = json.loads(receipt.read_text(encoding="utf-8"))
    extra = dict(document["payload"]["commands"][0])
    extra["command_id"] = "unregistered.command"
    document["payload"]["commands"].append(extra)
    document["receipt_payload_sha256"] = tool._canonical_hash(document["payload"])
    receipt.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="命令闭包不精确"):
        tool.verify_clean_wheel_receipt(
            receipt,
            wheel=wheel,
            dependency_lock=lock,
        )

    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path / "policy")
    document = json.loads(receipt.read_text(encoding="utf-8"))
    command = next(
        item
        for item in document["payload"]["commands"]
        if item["command_id"] == "installed.help"
    )
    command.update(expected="failure", exit_code=1)
    document["receipt_payload_sha256"] = tool._canonical_hash(document["payload"])
    receipt.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="固定协议"):
        tool.verify_clean_wheel_receipt(
            receipt,
            wheel=wheel,
            dependency_lock=lock,
        )


def test_clean_wheel_receipt_verifier_rejects_hash_only_self_claim(tmp_path: Path) -> None:
    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path)
    wheel.write_bytes(b"changed wheel")
    with pytest.raises(ValueError, match="当前输入字节"):
        tool.verify_clean_wheel_receipt(
            receipt,
            wheel=wheel,
            dependency_lock=lock,
        )


@pytest.mark.parametrize("version", ("1.0.0", "1.1.0", "2.0.0rc1"))
def test_clean_wheel_receipt_uses_input_wheel_version(tmp_path: Path, version: str) -> None:
    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path, version)
    assert tool.verify_clean_wheel_receipt(
        receipt, wheel=wheel, dependency_lock=lock,
    )["status"] == "pass"


@pytest.mark.parametrize("installed_version", ("QuantWitness 1.0.0", "QuantWitness 1.1.0-extra"))
def test_clean_wheel_receipt_rejects_installed_version_mismatch(
    tmp_path: Path, installed_version: str,
) -> None:
    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path)
    document = json.loads(receipt.read_text(encoding="utf-8"))
    document["payload"]["installed_version"] = installed_version
    document["receipt_payload_sha256"] = tool._canonical_hash(document["payload"])
    receipt.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="安装版本与 wheel 元数据不一致"):
        tool.verify_clean_wheel_receipt(receipt, wheel=wheel, dependency_lock=lock)


@pytest.mark.parametrize("exit_code", (0, 2))
def test_clean_wheel_receipt_requires_draft_lint_exit_one(tmp_path: Path, exit_code: int) -> None:
    tool, receipt, wheel, lock = _clean_wheel_receipt_fixture(tmp_path)
    document = json.loads(receipt.read_text(encoding="utf-8"))
    command = next(
        item for item in document["payload"]["commands"]
        if item["command_id"] == "package.lint"
    )
    command.update(expected="success" if exit_code == 0 else "failure", exit_code=exit_code)
    document["receipt_payload_sha256"] = tool._canonical_hash(document["payload"])
    receipt.write_text(json.dumps(document), encoding="utf-8")
    with pytest.raises(ValueError, match="固定协议|exit=1"):
        tool.verify_clean_wheel_receipt(receipt, wheel=wheel, dependency_lock=lock)
