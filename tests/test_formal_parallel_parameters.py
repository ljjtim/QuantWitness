from __future__ import annotations

from argparse import Namespace
import json
from pathlib import Path
import sqlite3

import duckdb
import pytest

from research_pipeline.application import research_run
from research_pipeline.cli.parser import build_parser
from research_pipeline.platform import typed_canonical_hash


@pytest.fixture(autouse=True)
def forbid_database_connections(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("公开并行参数测试禁止数据库连接和隐式执行")

    for name in ("connect", "default_connection", "sql", "query", "execute", "executemany"):
        monkeypatch.setattr(duckdb, name, forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setattr(sqlite3.dbapi2, "connect", forbidden)


def _arguments(root: Path, entry: str = "run") -> list[str]:
    if entry == "workspace-execute":
        return ["workspace", "execute", "--workspace", str(root / "workspace"),
                "--catalog-lock", str(root / "catalog")]
    common = ["--plan", str(root / "plan"), "--clock", "2026-10-18T00:00:00+08:00",
              "--root-seed", "7"]
    if entry == "workspace-run":
        return ["workspace", "run", "--workspace", str(root / "workspace"),
                "--execution", "execution", *common]
    return ["run", *common, "--input-snapshot-manifest", str(root / "input.json"),
            "--artifact-root", str(root / "artifacts"),
            "--handoff-out", str(root / "handoff.json"),
            "--run-root", str(root / "run"), "--result-store", str(root / "results")]


@pytest.mark.parametrize("entry", ["run", "workspace-run", "workspace-execute"])
@pytest.mark.parametrize("option,value", [
    ("--mode", "unknown"), ("--workers", "1.5"),
    ("--workers", "bad"), ("--workers", "0"), ("--workers", "-1"),
])
def test_public_parser_rejects_unsupported_parallelism(tmp_path, capsys, entry, option, value):
    with pytest.raises(SystemExit) as error:
        build_parser().parse_args([*_arguments(tmp_path, entry), option, value])
    assert error.value.code == 2
    assert "error" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("entry", ["run", "workspace-run", "workspace-execute"])
@pytest.mark.parametrize("explicit", [False, True])
def test_public_parser_accepts_serial_default_and_explicit_one(tmp_path, entry, explicit):
    arguments = _arguments(tmp_path, entry)
    if explicit:
        arguments += ["--mode", "deterministic_serial", "--workers", "1"]
    args = build_parser().parse_args(arguments)
    assert args.mode == "deterministic_serial"
    assert args.workers == (1 if explicit else None)
    assert research_run._resolve_worker_count(
        requested=args.workers, mode=args.mode, dag=None,
        capacity=research_run._runtime_resource_capacity(args),
    ) == 1


@pytest.mark.parametrize("mode,workers", [
    ("unknown", 1), ("bounded_parallel", -1),
    ("deterministic_serial", 2), ("deterministic_serial", 0),
    ("deterministic_serial", True), ("deterministic_serial", 1.0),
])
def test_formal_service_rejects_before_paths_liveness_and_plan(tmp_path, monkeypatch, mode, workers):
    def unexpected(*args, **kwargs):
        pytest.fail("拒绝不受支持参数前不得校验路径、启动心跳或读取计划")

    monkeypatch.setattr(research_run, "_validate_run_paths", unexpected)
    monkeypatch.setattr(research_run, "RuntimeLiveness", unexpected)
    monkeypatch.setattr(research_run, "load_operator_graph_research_plan", unexpected)
    with pytest.raises(ValueError):
        research_run._execute(Namespace(mode=mode, workers=workers))
    assert not list(tmp_path.iterdir())


def _write_invocation(root: Path, mode: str, workers: int) -> Path:
    args = build_parser().parse_args([*_arguments(root), "--workers", "1"])
    run_root = Path(args.run_root)
    research_run._write_or_verify_runtime_invocation(run_root, args)
    path = run_root / "operator-dag-invocation.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload.pop("invocation_hash")
    payload.update(mode=mode, workers=workers)
    payload["invocation_hash"] = typed_canonical_hash(payload)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


@pytest.mark.parametrize("mode,workers", [
    ("unknown", 2), ("partitioned_batch", 0), ("deterministic_serial", 2),
])
@pytest.mark.parametrize("operation", ["resume", "retry", "rerun"])
def test_old_invocation_rejected_without_rewrite_or_child(tmp_path, monkeypatch, mode, workers, operation):
    path = _write_invocation(tmp_path, mode, workers)
    before = path.read_bytes()
    entries = sorted(str(item.relative_to(tmp_path)) for item in tmp_path.rglob("*"))
    loaded = research_run._load_operator_invocation(path.parent)
    assert (loaded.mode, loaded.workers) == (mode, workers)

    def unexpected(*args, **kwargs):
        pytest.fail("旧非串行调用不得进入路径、计划和执行阶段")

    monkeypatch.setattr(research_run, "_validate_run_paths", unexpected)
    monkeypatch.setattr(research_run, "RuntimeLiveness", unexpected)
    monkeypatch.setattr(research_run, "load_operator_graph_research_plan", unexpected)
    with pytest.raises(ValueError):
        if operation == "rerun":
            research_run.rerun_operator_graph(
                parent_run_root=path.parent, child_run_root=tmp_path / "child", node_id="node",
            )
        else:
            research_run.resume_operator_graph(
                run_root=path.parent, retry_node_id="node" if operation == "retry" else None,
            )
    assert path.read_bytes() == before
    assert entries == sorted(str(item.relative_to(tmp_path)) for item in tmp_path.rglob("*"))


def test_serial_invocation_still_restores_exact_parameters(tmp_path, monkeypatch):
    path = _write_invocation(tmp_path, "deterministic_serial", 1)
    observed = []

    def execute(args):
        research_run._require_formal_execution_arguments(args)
        observed.append((args.mode, args.workers, args.runtime_retry_node))
        return {"status": "resumed"}

    monkeypatch.setattr(research_run, "_execute_operator_graph", execute)
    for node in (None, "node"):
        assert research_run.resume_operator_graph(run_root=path.parent, retry_node_id=node) == {"status": "resumed"}
    assert observed == [("deterministic_serial", 1, None), ("deterministic_serial", 1, "node")]


def test_governance_uses_operator_process_slots_not_worker_arithmetic(tmp_path):
    args = build_parser().parse_args([
        *_arguments(tmp_path), "--resource-state-dir", str(tmp_path / "governor"),
        "--resource-process-slots", "3", "--resource-timeout-seconds", "30",
    ])
    args.workers = 8
    research_run._validate_resource_governance_arguments(args, required_process_slots=3)
    with pytest.raises(ValueError, match="已准入算子的真实进程槽要求"):
        research_run._validate_resource_governance_arguments(args, required_process_slots=4)
    with pytest.raises(ValueError, match="deterministic_serial"):
        research_run._require_formal_execution_arguments(args)


@pytest.mark.parametrize("entry", ["run", "workspace-run", "workspace-execute"])
@pytest.mark.parametrize("mode", ["bounded_parallel", "partitioned_batch"])
def test_public_parallel_modes_preserve_explicit_worker_count(tmp_path, entry, mode):
    args = build_parser().parse_args([
        *_arguments(tmp_path, entry), "--mode", mode, "--workers", "2",
        "--resource-cpu-slots", "2",
    ])
    research_run._require_formal_execution_arguments(args)
    assert research_run._resolve_worker_count(
        requested=args.workers, mode=args.mode, dag=None,
        capacity=research_run._runtime_resource_capacity(args),
    ) == 2


@pytest.mark.parametrize("mode", ["bounded_parallel", "partitioned_batch"])
def test_parallel_invocation_restores_exact_parameters(tmp_path, monkeypatch, mode):
    path = _write_invocation(tmp_path, mode, 2)
    before = path.read_bytes()
    observed = []

    def execute(args):
        research_run._require_formal_execution_arguments(args)
        observed.append((args.mode, args.workers))
        return {"status": "resumed"}

    monkeypatch.setattr(research_run, "_execute_operator_graph", execute)
    assert research_run.resume_operator_graph(run_root=path.parent) == {"status": "resumed"}
    assert observed == [(mode, 2)]
    assert path.read_bytes() == before
