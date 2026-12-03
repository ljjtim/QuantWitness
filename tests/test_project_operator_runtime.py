from __future__ import annotations

import base64
import importlib.metadata
import json
from pathlib import Path
import sys
import time
from types import SimpleNamespace

import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.extensions import (
    AdmittedProjectOperatorRegistry,
    OperatorSpec,
    ParameterSpec,
    ParameterType,
    PortSpec,
    build_admitted_operator_registry,
    compile_project_operator_bundle,
    project_source_hash,
)
from research_pipeline.runtime import (
    RuntimeIntegrityError,
    RuntimeWorkerError,
    project_runtime_identity,
)
from research_pipeline.runtime.contracts import ArtifactRef, ResourceBudget
from research_pipeline.runtime.operator_registry import (
    admitted_implementation_manifest_hash,
    build_mainline_operator_registry,
)


pytestmark = pytest.mark.integration


BUDGET = ResourceBudget(3 * 1024 * 1024 * 1024, 1, 64 * 1024 * 1024, 3)


def test_worker_temp_measurement_ignores_path_removed_during_scan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from research_pipeline.platform import process_resources

    stable = tmp_path / "stable.bin"
    stable.write_bytes(b"stable")
    from contextlib import contextmanager

    class RemovedEntry:
        def is_dir(self):
            return False

        def stat(self):
            raise FileNotFoundError("Worker已删除临时文件")

    original_scandir = process_resources.os.scandir

    @contextmanager
    def scanned(path):
        with original_scandir(path) as entries:
            yield iter([*entries, RemovedEntry()])

    monkeypatch.setattr(process_resources.os, "scandir", scanned)

    assert process_resources._measure_attempt_tree_bytes(tmp_path) == len(
        b"stable"
    )


def _source(
    root: Path,
    behavior: str = "ok",
    artifact_type: str = "research.statistics.v1",
) -> Path:
    source = root / "source"
    source.mkdir(parents=True)
    if behavior == "nested-package":
        package = source / "project_entry"
        package.mkdir()
        (package / "__init__.py").write_text(
            "PREFIX = 'initialized:'\n",
            encoding="utf-8",
        )
        (package / "operator.py").write_text(
            f"""import hashlib
from . import PREFIX

def run(context, inputs, output_root):
    content = (PREFIX + str(context.parameters['value'])).encode('utf-8')
    target = output_root / 'result.bin'
    target.write_bytes(content)
    return {{
        'port': 'statistics',
        'artifact_type': '{artifact_type}',
        'relative_path': 'result.bin',
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': hashlib.sha256(b'{artifact_type}').hexdigest(),
        'byte_size': len(content),
    }}
""",
            encoding="utf-8",
        )
        return source
    if behavior.startswith("parquet"):
        sink = pa.BufferOutputStream()
        pq.write_table(
            pa.table({"metric": ["project.score"], "value": [5.0]}),
            sink,
        )
        encoded = base64.b64encode(sink.getvalue().to_pybytes()).decode("ascii")
        text = f"""import base64
import hashlib
# source-variant: {behavior}

def run(context, inputs, output_root):
    target = output_root / 'analysis' / 'metrics.parquet'
    target.parent.mkdir()
    target.write_bytes(base64.b64decode('{encoded}'))
    content = target.read_bytes()
    return {{
        'port': 'statistics',
        'artifact_type': '{artifact_type}',
        'relative_path': 'analysis/metrics.parquet',
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': hashlib.sha256(b'project.analysis.metrics.v1').hexdigest(),
        'byte_size': len(content),
    }}
"""
    elif behavior == "directory":
        text = f"""def run(context, inputs, output_root):
    directory = output_root / 'result'
    directory.mkdir()
    (directory / 'metrics.bin').write_bytes(b'metrics')
    (directory / 'audit.bin').write_bytes(b'audit')
    return output_root.commit_directory(
        port='statistics', artifact_type='{artifact_type}',
        relative_path='result', files=('audit.bin', 'metrics.bin'),
    )
"""
    elif behavior == "socket-subprocess":
        text = f"""import hashlib
import socket
import subprocess
import sys

def run(context, inputs, output_root):
    probe = socket.socket()
    probe.close()
    subprocess.run([sys.executable, '-c', 'print(1)'], check=True, capture_output=True)
    content = b'local-process-ok'
    target = output_root / 'result.bin'
    target.write_bytes(content)
    return {{
        'port': 'statistics',
        'artifact_type': '{artifact_type}',
        'relative_path': 'result.bin',
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': hashlib.sha256(b'{artifact_type}').hexdigest(),
        'byte_size': len(content),
    }}
"""
    elif behavior == "outside-write":
        text = f"""import hashlib

def run(context, inputs, output_root):
    (output_root.parent / 'outside.bin').write_bytes(b'bad')
    content = b'local-side-effect'
    (output_root / 'result.bin').write_bytes(content)
    return {{
        'port': 'statistics',
        'artifact_type': '{artifact_type}',
        'relative_path': 'result.bin',
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': hashlib.sha256(b'{artifact_type}').hexdigest(),
        'byte_size': len(content),
    }}
"""
    elif behavior == "import-error":
        text = """def run(context, inputs, output_root):
    raise ModuleNotFoundError(
        "No module named 'rp_missing_project_dependency_for_diagnostic'"
    )
"""
    elif behavior in {
        "background-fast",
        "background-success",
        "background-failure",
        "background-timeout",
    }:
        terminal = (
            "    raise RuntimeError('expected failure')\n"
            if behavior == "background-failure"
            else "    time.sleep(60)\n"
            if behavior == "background-timeout"
            else ""
        )
        observation_delay = "" if behavior == "background-fast" else "    time.sleep(0.2)\n"
        text = f"""import hashlib
import subprocess
import sys
import time

def run(context, inputs, output_root):
    child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])
    content = str(child.pid).encode('ascii')
    target = output_root / 'result.bin'
    target.write_bytes(content)
{observation_delay}{terminal}    return {{
        'port': 'statistics',
        'artifact_type': '{artifact_type}',
        'relative_path': 'result.bin',
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': hashlib.sha256(b'{artifact_type}').hexdigest(),
        'byte_size': len(content),
    }}
"""
    else:
        dynamic_import = "    __import__('pytz')\n" if behavior == "dynamic-undeclared" else ""
        text = f"""import hashlib
# source-variant: {behavior}

def run(context, inputs, output_root):
{dynamic_import}    content = ('result:' + str(context.parameters['value'])).encode('utf-8')
    target = output_root / 'result.bin'
    target.write_bytes(content)
    return {{
        'port': 'statistics',
        'artifact_type': '{artifact_type}',
        'relative_path': 'result.bin',
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': hashlib.sha256(b'{artifact_type}').hexdigest(),
        'byte_size': len(content),
    }}
"""
    if behavior == "dependency-before-entry":
        text = "raise RuntimeError('project_entry_loaded_before_dependency_check')\n" + text
    (source / "operator.py").write_text(text, encoding="utf-8")
    return source


def _registry(
    root: Path,
    behavior: str = "ok",
    artifact_type: str = "research.statistics.v1",
    entry_module: str = "operator",
    dependency_lock: dict[str, str] | None = None,
) -> AdmittedProjectOperatorRegistry:
    source = _source(root, behavior, artifact_type)
    spec = OperatorSpec.build(
        operator_id="research.event.analyst_revision",
        operator_version="1.0.0",
        input_ports=(),
        output_ports=(PortSpec("statistics", artifact_type),),
        parameters=(ParameterSpec("value", ParameterType.INTEGER),),
        strategy_roles=(),
        resource_profile=BUDGET.to_dict(),
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    bundle = compile_project_operator_bundle(
        source_root=source,
        output_root=root / "bundles",
        project_id="analyst-revision",
        operator_spec=spec,
        entry_module=entry_module,
        entry_function="run",
        dependency_lock=dependency_lock or {},
        registered_operator_specs=build_mainline_operator_registry().operator_specs,
        project_artifact_types=(artifact_type,),
    )
    registry = build_admitted_operator_registry(
        (bundle,),
        builtin_registry=build_mainline_operator_registry(),
    )
    assert isinstance(registry, AdmittedProjectOperatorRegistry)
    return registry


def _admission_registry(root: Path) -> AdmittedProjectOperatorRegistry:
    source = root / "source"
    source.mkdir(parents=True)
    (source / "operator.py").write_text(
        """import json

def run(context, inputs, output_root):
    request_id = context.parameters['minute_request_id']
    by_port = {item.port: item for item in inputs}
    facts = dict(by_port['minute_admission'].admission(request_id))
    directory = output_root / 'result'
    directory.mkdir()
    (directory / 'facts.json').write_text(
        json.dumps(facts, sort_keys=True, separators=(',', ':')),
        encoding='utf-8',
    )
    return output_root.commit_directory(
        port='statistics',
        artifact_type='research.statistics.v1',
        relative_path='result',
        files=('facts.json',),
    )
""",
        encoding="utf-8",
    )
    spec = OperatorSpec.build(
        operator_id="research.test.minute-admission",
        operator_version="1.0.0",
        input_ports=(PortSpec("minute_admission", "data.minute-bars.1m.v1"),),
        output_ports=(PortSpec("statistics", "research.statistics.v1"),),
        parameters=(ParameterSpec("minute_request_id", ParameterType.STRING),),
        strategy_roles=(),
        resource_profile=BUDGET.to_dict(),
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    bundle = compile_project_operator_bundle(
        source_root=source,
        output_root=root / "bundles",
        project_id="minute-admission-test",
        operator_spec=spec,
        entry_module="operator",
        entry_function="run",
        dependency_lock={},
        registered_operator_specs=build_mainline_operator_registry().operator_specs,
        project_artifact_types=("research.statistics.v1",),
    )
    registry = build_admitted_operator_registry(
        (bundle,),
        builtin_registry=build_mainline_operator_registry(),
    )
    assert isinstance(registry, AdmittedProjectOperatorRegistry)
    return registry


def test_project_runtime_identity_binds_admitted_bundle(tmp_path: Path) -> None:
    registry = _registry(tmp_path / "project")
    identity = project_runtime_identity(
        registry,
        "research.event.analyst_revision",
        "1.0.0",
    )
    assert identity.bundle_hash == registry.bundle_hashes[0]
    assert len(identity.identity_hash) == 64


def test_project_worker_commits_closed_directory_on_one_port(tmp_path: Path) -> None:
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt

    registry = _registry(tmp_path / "project", "directory")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=next(iter(registry.implementation_identities)),
        node_id="factor", run_id="run-1", attempt_id="attempt-1", attempt_root=attempt,
        inputs=(), parameters={"value": 1}, fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0, budget=BUDGET,
    )
    assert len(result.outputs) == 1
    assert result.outputs[0].path.is_dir()
    assert {item["relative_path"] for item in result.outputs[0].commit["files"]} == {
        "audit.bin", "metrics.bin",
    }


def test_project_worker_consumes_verified_minute_admission(tmp_path: Path) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        ProjectRuntimeInput,
        execute_project_worker_attempt,
    )

    registry = _admission_registry(tmp_path / "project")
    request_id = "minute_observations"
    artifact = ArtifactRef(
        "minute_admission",
        "data.minute-bars.1m.v1",
        "a" * 64,
        "b" * 64,
    )
    admission = {
        "plan_hash": "1" * 64,
        "dataset_id": "example.minute_bar",
        "dataset_version": 1,
        "field_ids": ["event_time", "instrument", "close"],
        "time_range": {
            "start": "2024-01-01T00:00:00+00:00",
            "end": "2024-02-01T00:00:00+00:00",
        },
        "as_of": "2024-02-02T00:00:00+00:00",
        "source_revision_hash": "2" * 64,
        "physical_snapshot_id": "3" * 64,
        "input_claim_ceiling": "research_observation",
        "availability_policy_hash": "4" * 64,
    }
    runtime_input = ProjectRuntimeInput.from_verified(
        artifact,
        b'{"request_id":"minute_observations"}',
        "c" * 64,
        request_admissions={
            request_id: {
                "source_identity": artifact.artifact_key,
                "schema_hash": "c" * 64,
                "admission": admission,
            }
        },
    )
    attempt = tmp_path / "attempt"
    attempt.mkdir()

    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=next(iter(registry.implementation_identities)),
        node_id="validity",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(runtime_input,),
        parameters={"minute_request_id": request_id},
        fixed_clock="2026-09-25T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
    )

    assert json.loads(
        (result.outputs[0].path / "facts.json").read_text(encoding="utf-8")
    ) == admission
    assert result.request_traces == {
        "minute_admission": {
            request_id: {
                "source_identity": artifact.artifact_key,
                "schema_hash": "c" * 64,
                "metadata_only": True,
            }
        }
    }


@pytest.mark.parametrize("dependency_name,distribution_name", [("pyarrow", "pyarrow"), ("yaml", "PyYAML")])
def test_project_worker_accepts_installed_dependency_version(tmp_path, dependency_name, distribution_name):
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt

    registry = _registry(tmp_path / "project", dependency_lock={
        dependency_name: importlib.metadata.version(distribution_name),
    })
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="factor", run_id="run-1", attempt_id="attempt-1", attempt_root=attempt,
        inputs=(), parameters={"value": 7}, fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0, budget=ResourceBudget(BUDGET.memory_bytes, 1, BUDGET.temp_bytes, 30),
    )
    assert result.outputs[0].path.read_bytes() == b"result:7"


@pytest.mark.parametrize("dependency_lock,error_code", [
    ({"pyarrow": "0.0.0"}, "project_dependency_version_mismatch"),
    ({"rp_test_uninstalled_dependency": "1.0.0"}, "project_dependency_missing"),
])
def test_project_worker_rejects_dependency_before_loading_entry(tmp_path, dependency_lock, error_code):
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt

    # 静态构建不要求安装声明的版本；实际执行必须先拒绝，不能加载入口。
    registry = _registry(tmp_path / "project", "dependency-before-entry", dependency_lock=dependency_lock)
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    with pytest.raises(RuntimeWorkerError) as failure:
        execute_project_worker_attempt(
            registry=registry, implementation_id=next(iter(registry.implementation_identities)),
            node_id="factor", run_id="run-1", attempt_id="attempt-1", attempt_root=attempt,
            inputs=(), parameters={"value": 7}, fixed_clock="2026-08-31T00:00:00+08:00",
            root_seed=0, budget=ResourceBudget(BUDGET.memory_bytes, 1, BUDGET.temp_bytes, 30),
        )
    assert failure.value.error_code == error_code
    assert not (attempt / "outputs").exists()


def test_project_worker_preserves_bounded_root_exception_details(tmp_path) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(tmp_path / "project", "import-error")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    with pytest.raises(RuntimeWorkerError) as failure:
        execute_project_worker_attempt(
            registry=registry,
            implementation_id=next(iter(registry.implementation_identities)),
            node_id="factor",
            run_id="run-1",
            attempt_id="attempt-1",
            attempt_root=attempt,
            inputs=(),
            parameters={"value": 7},
            fixed_clock="2026-08-31T00:00:00+08:00",
            root_seed=0,
            budget=ResourceBudget(
                BUDGET.memory_bytes, 1, BUDGET.temp_bytes, 30
            ),
        )
    assert failure.value.error_code == "ModuleNotFoundError"
    assert failure.value.diagnostic_exception_type == "ModuleNotFoundError"
    assert "rp_missing_project_dependency_for_diagnostic" in str(failure.value)


def test_project_code_change_changes_implementation_manifest(tmp_path: Path) -> None:
    first = _registry(tmp_path / "first")
    second = _registry(tmp_path / "second", "ok-v2")
    assert first.bundle_hashes != second.bundle_hashes
    assert admitted_implementation_manifest_hash(first) != (
        admitted_implementation_manifest_hash(second)
    )


def test_project_bundle_drift_fails_closed(tmp_path: Path) -> None:
    registry = _registry(tmp_path / "project")
    bundle = next(iter(registry.bundle_paths.values()))
    source = next(bundle.rglob("operator.py"))
    source.write_text(source.read_text(encoding="utf-8") + "\n# drift\n", encoding="utf-8")
    with pytest.raises(RuntimeIntegrityError, match="组合准入身份"):
        project_runtime_identity(
            registry,
            "research.event.analyst_revision",
            "1.0.0",
        )


def test_trusted_worker_does_not_intercept_dynamic_import(tmp_path: Path) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(tmp_path / "project", "dynamic-undeclared")
    implementation_id = next(iter(registry.implementation_identities))
    attempt = tmp_path / "attempt"
    attempt.mkdir()

    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=implementation_id,
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(),
        parameters={"value": 1},
        fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
    )

    assert result.outputs[0].path.read_bytes() == b"result:1"

def test_project_worker_executes_nested_package_initializer(tmp_path: Path) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(
        tmp_path / "project",
        "nested-package",
        entry_module="project_entry.operator",
    )
    implementation_id = next(iter(registry.implementation_identities))
    attempt = tmp_path / "attempt"
    attempt.mkdir()

    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=implementation_id,
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(),
        parameters={"value": 7},
        fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
    )

    assert result.outputs[0].path.read_bytes() == b"initialized:7"


def test_trusted_worker_allows_local_socket_and_subprocess(tmp_path: Path) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(tmp_path / "project", "socket-subprocess")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=next(iter(registry.implementation_identities)),
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(),
        parameters={"value": 1},
        fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
    )

    assert result.outputs[0].path.read_bytes() == b"local-process-ok"


def test_formal_process_slots_reject_worker_descendant_overcommit(
    tmp_path: Path,
) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(tmp_path / "project", "background-success")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    with pytest.raises(RuntimeWorkerError) as failure:
        execute_project_worker_attempt(
            registry=registry,
            implementation_id=next(iter(registry.implementation_identities)),
            node_id="factor",
            run_id="run-1",
            attempt_id="attempt-1",
            attempt_root=attempt,
            inputs=(),
            parameters={"value": 1},
            fixed_clock="2026-08-31T00:00:00+08:00",
            root_seed=0,
            budget=BUDGET,
            process_slots=2,
        )

    assert failure.value.error_code == "project_worker_process_slots_exceeded"
    usage = failure.value.failure_payload["exceeded"]["process_slots"]
    assert usage["actual"] > usage["limit"] == 2


def test_trusted_worker_allows_local_side_effects_but_only_commits_declared_output(tmp_path: Path) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(tmp_path / "project", "outside-write")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    result = execute_project_worker_attempt(
        registry=registry,
        implementation_id=next(iter(registry.implementation_identities)),
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(),
        parameters={"value": 1},
        fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
    )
    assert (attempt / "outside.bin").read_bytes() == b"bad"
    assert result.outputs[0].path.read_bytes() == b"local-side-effect"

@pytest.mark.parametrize(
    "behavior",
    ["background-fast", "background-success", "background-failure", "background-timeout"],
)
def test_worker_cleans_observed_descendants_on_every_terminal_path(
    tmp_path: Path,
    behavior: str,
) -> None:
    from research_pipeline.runtime.project_operator_runtime import (
        execute_project_worker_attempt,
    )

    registry = _registry(tmp_path / "project", behavior)
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    budget = BUDGET
    if behavior in {"background-fast", "background-success"}:
        execute_project_worker_attempt(
            registry=registry,
            implementation_id=next(iter(registry.implementation_identities)),
            node_id="factor",
            run_id="run-1",
            attempt_id="attempt-1",
            attempt_root=attempt,
            inputs=(),
            parameters={"value": 1},
            fixed_clock="2026-08-31T00:00:00+08:00",
            root_seed=0,
            budget=budget,
        )
    else:
        with pytest.raises(RuntimeWorkerError):
            execute_project_worker_attempt(
                registry=registry,
                implementation_id=next(iter(registry.implementation_identities)),
                node_id="factor",
                run_id="run-1",
                attempt_id="attempt-1",
                attempt_root=attempt,
                inputs=(),
                parameters={"value": 1},
                fixed_clock="2026-08-31T00:00:00+08:00",
                root_seed=0,
                budget=budget,
            )
    pid = int((attempt / "outputs" / "result.bin").read_text(encoding="ascii"))
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and _pid_exists(pid):
        time.sleep(0.02)
    assert not _pid_exists(pid)


def test_resource_lease_failure_stops_long_worker_and_descendants(tmp_path):
    from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt
    registry = _registry(tmp_path / "project", "background-timeout")
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    pid_file = attempt / "outputs" / "result.bin"
    error = RuntimeWorkerError("资源租约 heartbeat 失败: PermissionError", error_code="resource_lease_failed")
    def check():
        if pid_file.is_file() and pid_file.stat().st_size:
            raise error
    started = time.monotonic()
    with pytest.raises(RuntimeWorkerError) as caught:
        execute_project_worker_attempt(
            registry=registry, implementation_id=next(iter(registry.implementation_identities)),
            node_id="factor", run_id="run-lease", attempt_id="attempt-lease", attempt_root=attempt,
            inputs=(), parameters={"value": 1}, fixed_clock="2026-11-09T00:00:00+08:00",
            root_seed=0, budget=ResourceBudget(BUDGET.memory_bytes, 1, BUDGET.temp_bytes, 30),
            resource_check=check,
        )
    assert caught.value is error
    assert time.monotonic() - started < 15
    pid = int(pid_file.read_text(encoding="ascii"))
    assert not _pid_exists(pid)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object 合同")
def test_windows_worker_cleans_fast_descendant_when_supervisor_misses_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from research_pipeline.runtime import project_operator_runtime
    from research_pipeline.platform import process_resources

    registry = _registry(tmp_path / "project", "background-fast")
    attempt = tmp_path / "attempt"
    attempt.mkdir()

    def missed_process(pid: int) -> psutil.Process:
        if pid == process_resources.os.getpid():
            return psutil.Process(pid)
        raise psutil.NoSuchProcess(pid)

    monkeypatch.setattr(
        process_resources,
        "psutil",
        SimpleNamespace(
            Process=missed_process,
            Error=psutil.Error,
            NoSuchProcess=psutil.NoSuchProcess,
            wait_procs=psutil.wait_procs,
        ),
    )
    project_operator_runtime.execute_project_worker_attempt(
        registry=registry,
        implementation_id=next(iter(registry.implementation_identities)),
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=attempt,
        inputs=(),
        parameters={"value": 1},
        fixed_clock="2026-08-31T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
    )

    pid = int((attempt / "outputs" / "result.bin").read_text(encoding="ascii"))
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and _pid_exists(pid):
        time.sleep(0.02)
    assert not _pid_exists(pid)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object 合同")
def test_windows_worker_rejects_execution_when_job_binding_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from research_pipeline.runtime import project_operator_worker

    attempt = tmp_path / "attempt"
    attempt.mkdir()
    task = attempt / "task.json"
    result = attempt / "result.json"
    task.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(
        project_operator_worker,
        "_bind_windows_descendants_to_worker_lifetime",
        lambda: False,
    )

    exit_code = project_operator_worker.main(
        [
            "--attempt-root",
            str(attempt),
            "--task",
            str(task),
            "--result",
            str(result),
        ]
    )

    assert exit_code == 1
    assert json.loads(result.read_text(encoding="utf-8")) == {
        "status": "failed",
        "error_code": "project_worker_job_binding_failed",
        "exception_type": "ValueError",
        "message": "project_worker_job_binding_failed",
    }


def _pid_exists(pid: int) -> bool:
    try:
        return psutil.pid_exists(pid)
    except (psutil.Error, OSError, RuntimeError):
        return False


def test_worker_cleanup_reports_direct_process_only_when_psutil_is_unavailable(
    monkeypatch,
) -> None:
    import research_pipeline.runtime.project_operator_runtime as worker_runtime

    class DirectProcess:
        pid = 123456

        def __init__(self) -> None:
            self.killed = False

        def poll(self):
            return 1 if self.killed else None

        def kill(self) -> None:
            self.killed = True

        def wait(self, timeout: float) -> int:
            assert timeout == 2.0
            return 1

    direct = DirectProcess()

    def unavailable_process(_pid: int):
        raise worker_runtime.psutil.AccessDenied(pid=_pid)

    monkeypatch.setattr(worker_runtime.psutil, "Process", unavailable_process)
    status = worker_runtime._terminate_process_tree(direct)

    assert status == "direct_process_only"
    assert direct.killed is True
