"""资源验收前中断不发布，验收后发布的节点可在新进程恢复。"""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest

from research_pipeline.runtime import EventStore
from test_runtime_operator_dag import _service, _execute_with_actions
from test_runtime_remediation_integration import _arguments


_CHILD = r'''
import os
from pathlib import Path
import sys
from unittest.mock import patch
from research_pipeline.runtime import CheckpointStore
from test_runtime_operator_dag import _service, _execute_with_actions
from test_runtime_remediation_integration import _arguments

root, boundary = Path(sys.argv[1]), sys.argv[2]
commit = CheckpointStore.commit_bytes

def interrupted(store, **kwargs):
    gate = kwargs["before_publish"]
    hook = kwargs.get("phase_hook")
    def before_publish():
        if boundary == "before_acceptance":
            os._exit(73)
        gate()
    def phase(name):
        if hook is not None:
            hook(name)
        if name == "renamed" and boundary == "after_publication":
            os._exit(73)
    kwargs.update(before_publish=before_publish, phase_hook=phase)
    return commit(store, **kwargs)

with patch.object(CheckpointStore, "commit_bytes", interrupted):
    _execute_with_actions(_service(), **_arguments(root))
'''


@pytest.mark.parametrize("boundary", ["before_acceptance", "after_publication"])
def test_process_exit_preserves_resource_acceptance_boundary(tmp_path, boundary):
    root = tmp_path / "run"
    project = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join((str(project / "src"), str(project / "tests")))
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    child = subprocess.run(
        [sys.executable, "-B", "-c", _CHILD, str(root), boundary],
        env=env, capture_output=True, text=True, timeout=60,
    )
    assert child.returncode == 73, child.stdout + child.stderr
    published = list((root / "checkpoints").iterdir())
    assert bool(published) is (boundary == "after_publication")
    assert not any(event.kind == "checkpoint_committed" for event in EventStore(root).read_events())
    recovered = _execute_with_actions(_service(), **_arguments(root), resume=True)
    assert recovered["status"] == "succeeded"
    assert ("producer" in recovered["reused_nodes"]) is (boundary == "after_publication")
    assert all(value == "succeeded" for value in EventStore(root).replay().node_statuses.values())
