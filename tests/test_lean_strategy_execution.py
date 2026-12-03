"""LEAN配置覆盖、节点超时和资源退出必须先于节点交接。"""
from contextlib import nullcontext
import json
from types import SimpleNamespace
import time

import pytest

from research_pipeline.platform.resource_budget import ResourceBudget
from research_pipeline.runtime.lean import execution as execution
from research_pipeline.runtime.errors import RuntimeWorkerError


def test_frozen_config_keeps_urls_and_changes_backtesting_feed(tmp_path):
    installation = tmp_path / "installation"
    (installation / "rp-integration").mkdir(parents=True)
    (installation / "rp-integration/config-template.json").write_text('''{
      // 引擎配置
      "link": "https://example.invalid/config",
      "environments": {"backtesting": {"data-feed-handler": "old", "history-provider": "old-history"}}
    }''', encoding="utf-8")
    runtime = dict(installation_root=str(installation), python_environment_relative="venv",
        config_template_relative="rp-integration/config-template.json")
    from research_pipeline.domain.lean_algorithm import LeanAlgorithm, LeanAlgorithmLimits, LeanDataBinding, LeanStrategyDeclaration
    declaration = LeanStrategyDeclaration(strategy_id="test", bundle_id="bundle",
        limits=LeanAlgorithmLimits(initialize_seconds=30, time_step_seconds=60),
        algorithm=LeanAlgorithm(language="Python", entry_file="algorithm.py", type_name="Example"),
        input_bindings=(LeanDataBinding(binding_id="bars", input_port="bars", request_id="prices",
                                       kind="bars", resolution="1m", columns=("close",)),))
    execution._engine_config(runtime, tmp_path, "test-run", declaration)
    result = json.loads((tmp_path / "config.json").read_text(encoding="utf-8"))
    assert result["link"] == "https://example.invalid/config"
    assert result["environments"]["backtesting"]["data-feed-handler"] == "QuantWitness.LeanInput.ParquetDataFeed"
    assert result["environments"]["backtesting"]["history-provider"] == "QuantWitness.LeanInput.NativeHistoryProvider"
    assert result["algorithm-language"] == "Python"
    assert result["parquet-input-manifest"] == str(tmp_path / "input.json")


@pytest.mark.parametrize("failure", ["timeout", "memory", "processes", "scratch", "exit", "lease"])
def test_engine_failure_cleans_process_tree_before_return(tmp_path, monkeypatch, failure):
    worker = SimpleNamespace(pid=123, returncode=7 if failure == "exit" else None,
        poll=lambda: 7 if failure == "exit" else None)
    cleaned = []
    monkeypatch.setattr(execution, "_engine_process", lambda *args: nullcontext(worker))
    monkeypatch.setattr(execution, "_project_sampling_scope", lambda root: nullcontext(None))
    monkeypatch.setattr(execution, "_project_process_usage", lambda *args, **kwargs:
        (1001 if failure == "memory" else 100, 4 if failure == "processes" else 3))
    monkeypatch.setattr(execution, "_measure_attempt_tree_bytes", lambda root: 1001 if failure == "scratch" else 100)
    monkeypatch.setattr(execution, "_terminate_process_tree", lambda process, **kwargs: cleaned.append(process) or "complete")
    context = SimpleNamespace(effective_resource_budget=ResourceBudget(1000, 1, 1000, 30), process_slots=3, work_dir=tmp_path)
    def check():
        if failure == "lease":
            raise RuntimeWorkerError("资源租约 heartbeat 失败: PermissionError", error_code="resource_lease_failed")
        return context.effective_resource_budget
    context.remaining_resource_budget = check
    with pytest.raises(RuntimeWorkerError) as caught:
        execution._run_engine(tmp_path, context, time.monotonic() - (31 if failure == "timeout" else 0), {})
    assert caught.value.error_code == {"timeout": "lean_node_timeout", "exit": "lean_engine_failed", "lease": "resource_lease_failed"}.get(failure, "lean_resource_exceeded")
    assert cleaned == [worker]
    assert json.loads((tmp_path / "resource-usage.json").read_text(encoding="utf-8"))["cleanup_status"] == "complete"

@pytest.mark.skipif(execution.sys.platform != "win32", reason="Windows Job 生命周期")
def test_direct_launcher_releases_descendants_when_supervisor_exits(tmp_path):
    import os
    from pathlib import Path
    import subprocess
    import sys

    import psutil

    worker = tmp_path / "engine.py"
    worker.write_text("import os,subprocess,sys,time\n"
                      "from pathlib import Path\n"
                      "child=subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(45)'])\n"
                      "Path('pids.txt').write_text(f'{os.getpid()} {child.pid}')\n"
                      "time.sleep(45)\n", encoding="utf-8")
    runtime = dict(installation_root=sys.base_prefix, dotnet_relative=sys.executable,
                   launcher_relative=str(worker), python_environment_relative=".",
                   python_library_relative=f"python{sys.version_info.major}{sys.version_info.minor}.dll")
    code = ("from pathlib import Path\nimport os, time\n"
            "from research_pipeline.runtime.lean.execution import _engine_process\n"
            f"with _engine_process(Path({str(tmp_path)!r}), {runtime!r}, 1, 'Local\\QW-' + str(os.getpid())):\n"
            f"    while not Path({str(tmp_path / 'pids.txt')!r}).exists(): time.sleep(.02)\n"
            "    os._exit(0)\n")
    env = os.environ | {"PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    subprocess.run([sys.executable, "-c", code], env=env, check=True, timeout=25)
    for pid in map(int, (tmp_path / "pids.txt").read_text().split()):
        try:
            psutil.Process(pid).wait(timeout=5)
        except psutil.NoSuchProcess:
            pass
