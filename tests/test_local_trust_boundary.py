"""可信本地文件操作与正式提交边界的实际 worker 验收。"""

import os
from pathlib import Path
import subprocess

import pytest

from research_pipeline.data_plane import PathRolePolicy, SnapshotIntegrityError
from research_pipeline.extensions import (
    OperatorSpec, PortSpec, build_admitted_operator_registry,
    compile_project_operator_bundle, project_source_hash,
)
from research_pipeline.runtime import RuntimeWorkerError
from research_pipeline.runtime.contracts import ResourceBudget
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.project_operator_runtime import execute_project_worker_attempt


ROOT = Path(__file__).resolve().parents[1]


def _worker(tmp_path, behavior):
    source = tmp_path / "source"
    source.mkdir(parents=True)
    code = '''import hashlib
import os
import tempfile
import time

def run(context, inputs, output_root):
    with tempfile.TemporaryDirectory() as temporary:
        first = os.path.join(temporary, 'first')
        second = os.path.join(temporary, 'second')
        with open(first, 'wb') as handle:
            handle.write(b'local-ok')
        os.replace(first, second)
        with open(second, 'rb') as handle:
            content = handle.read()
    (output_root.parent / 'side-effect.txt').write_text('trusted')
    if BEHAVIOR == 'timeout':
        time.sleep(60)
    target = output_root / 'result.bin'
    target.write_bytes(content)
    relative = '../side-effect.txt' if BEHAVIOR == 'escape' else 'result.bin'
    digest = '0' * 64 if BEHAVIOR == 'tamper' else hashlib.sha256(content).hexdigest()
    return {'port': 'statistics', 'artifact_type': 'research.statistics.v1',
            'relative_path': relative, 'content_hash': digest,
            'schema_hash': hashlib.sha256(b'schema').hexdigest(), 'byte_size': len(content)}
'''.replace('BEHAVIOR', repr(behavior))
    (source / "operator.py").write_text(code, encoding="utf-8")
    budget = ResourceBudget(1024 * 1024 * 1024, 1, 64 * 1024 * 1024, 3)
    spec = OperatorSpec.build(
        operator_id="research.local.trust", operator_version="1.0.0",
        input_ports=(), output_ports=(PortSpec("statistics", "research.statistics.v1"),),
        parameters=(), strategy_roles=(), resource_profile=budget.to_dict(),
        determinism_mode="deterministic", seed_policy="none", code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    builtin = build_mainline_operator_registry()
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=tmp_path / "bundles", project_id="local-trust",
        operator_spec=spec, entry_module="operator", entry_function="run", dependency_lock={},
        registered_operator_specs=builtin.operator_specs,
        project_artifact_types=("research.statistics.v1",),
    )
    registry = build_admitted_operator_registry((bundle,), builtin_registry=builtin)
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    return execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="trust", run_id="run", attempt_id="attempt", attempt_root=attempt,
        inputs=(), parameters={}, fixed_clock="2026-09-07T00:00:00+08:00", root_seed=0,
        budget=budget,
    )


def test_supported_directories_junctions_hardlinks_tempfile_and_replace_work(tmp_path):
    root = tmp_path / "data"
    root.mkdir()
    original = root / "original.bin"
    original.write_bytes(b"same-content")
    alias = root / "alias.bin"
    os.link(original, alias)
    policy = PathRolePolicy()
    assert policy.resolve_contained_path(
        allowed_root=root, candidate=alias, root_role="data", path_role="input", expected_kind="file",
    ).read_bytes() == b"same-content"
    junction = tmp_path / "linked-root"
    if os.name == "nt":
        subprocess.run(["cmd", "/c", "mklink", "/J", str(junction), str(root)], check=True, capture_output=True)
    else:
        junction.symlink_to(root, target_is_directory=True)
    try:
        assert policy.resolve_root(junction, role="data") == root.resolve()
    finally:
        if os.name == "nt":
            junction.rmdir()
        else:
            junction.unlink()
    result = _worker(tmp_path / "worker", "normal")
    assert result.outputs[0].path.read_bytes() == b"local-ok"
    assert (tmp_path / "worker/attempt/side-effect.txt").read_text() == "trusted"


@pytest.mark.parametrize("behavior", ["escape", "tamper", "timeout"])
def test_output_escape_commit_tamper_and_timeout_still_fail(tmp_path, behavior):
    with pytest.raises(RuntimeWorkerError):
        _worker(tmp_path, behavior)
    if behavior == "timeout":
        assert not (tmp_path / "attempt/outputs/result.bin").exists()
    root = tmp_path / "contained"
    root.mkdir()
    with pytest.raises(SnapshotIntegrityError, match="越出"):
        PathRolePolicy().resolve_contained_path(
            allowed_root=root, candidate=tmp_path / "outside", root_role="root",
            path_role="output", expected_kind="any",
        )


def test_framework_does_not_claim_to_sandbox_arbitrary_python_side_effects():
    worker = (ROOT / "src/research_pipeline/runtime/project_operator_worker.py").read_text(encoding="utf-8")
    assert "_install_execution_constraints" not in worker
    assert "sys.addaudithook" not in worker
    assert "builtins.open =" not in worker
    assert "不是安全沙箱" in (ROOT / "EXTENSIONS.md").read_text(encoding="utf-8")
    for module in ("worker_security.py", "project_isolation.py"):
        assert not (ROOT / "src/research_pipeline/runtime" / module).exists()
