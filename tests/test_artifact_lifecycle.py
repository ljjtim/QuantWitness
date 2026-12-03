"""成功交接释放、失败恢复和 GC 预览只使用本次临时文件。"""
from __future__ import annotations

from argparse import Namespace
import json
import os
from pathlib import Path
import shutil
from types import SimpleNamespace

import duckdb
import pytest

from research_pipeline.runtime import RuntimeIntegrityError
import sqlite3

from research_pipeline.runtime import EventStore, RuntimeIntegrityError, RuntimeNodeOutputs, RuntimeNodeValue
from research_pipeline.runtime.artifact_lifecycle import AttemptArtifactLifecycle
from research_pipeline.runtime.external_artifact import ExternalArtifactStore
from research_pipeline.platform.immutable_files import freeze_file
from research_pipeline.operations.gc import (
    ArtifactGcError, apply_artifact_gc, plan_artifact_gc, purge_artifact_quarantine,
)


@pytest.fixture(autouse=True)
def no_database(monkeypatch, tmp_path, tmp_path_factory):
    assert tmp_path.resolve().is_relative_to(tmp_path_factory.getbasetemp().resolve())
    def denied(*args, **kwargs):
        raise AssertionError("生命周期测试禁止连接数据库")
    monkeypatch.setattr(duckdb, "connect", denied)
    monkeypatch.setattr(sqlite3, "connect", denied)


def test_purge_keeps_shared_result_bytes_readonly(tmp_path):
    root = tmp_path / "run"
    candidate = root / "quarantine" / "cache-fixture"
    candidate.mkdir(parents=True)
    temporary = candidate / "rows.parquet"
    result = tmp_path / "result.parquet"
    temporary.write_bytes(b"shared-result")
    os.link(temporary, result)
    freeze_file(temporary)

    removed = purge_artifact_quarantine(root, ttl_seconds=0, now_ns=10**20, apply=True)

    assert removed == ("quarantine/cache-fixture",)
    assert not candidate.exists()
    assert result.read_bytes() == b"shared-result"
    assert result.stat().st_mode & 0o222 == 0


def _events(root, *, success=True):
    events = EventStore(root)
    for status in ("created", "planned", "running"):
        events.append("run", "run_status_changed", {"status": status}, command_id="run-" + status)
    for status in ("pending", "ready", "running", *(("succeeded",) if success else ())):
        events.append("run", "node_status_changed", {"status": status}, command_id="node-" + status, node_id="node")
    for status in ("pending", "admitted", "ready", "running", *(("succeeded",) if success else ())):
        events.append("run", "attempt_status_changed", {"status": status}, command_id="attempt-" + status, node_id="node", attempt_id="attempt")


def _handoff(tmp_path, *, success=True, exited=True):
    root = tmp_path / "run"
    source = root / "work" / "attempt" / "outputs" / "value.bin"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"payload" * 17)
    (source.parent.parent / "receipt.json").write_text("{}", encoding="utf-8")
    external = ExternalArtifactStore(root / "external-artifacts")
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    output = SimpleNamespace(path=source, port="value", artifact_type="fixture.output", commit={})
    commit = ProjectNodeRunner._commit_project_worker_output(external, output)
    _events(root, success=success)
    lifecycle = AttemptArtifactLifecycle(root, "node", "attempt", external)
    lifecycle.register_worker(output, commit, worker_exited=exited)
    lifecycle.resources_accepted = True
    return root, source, external, commit, lifecycle


def test_success_releases_only_payload_and_measures_actual_bytes(tmp_path):
    root, source, external, commit, lifecycle = _handoff(tmp_path)
    size = source.stat().st_size
    report = lifecycle.release(checkpoint_committed=True)
    assert (report["released_files"], report["released_bytes"]) == (1, size)
    assert not source.exists()
    assert (source.parent.parent / "receipt.json").exists()
    assert external.verify(commit.semantic_hash) == commit
    assert json.loads((root / "work/attempt/artifact-lifecycle.json").read_text())["released_bytes"] == size


def test_partition_handoff_releases_copies_before_node_success(tmp_path):
    root, source, external, commit, lifecycle = _handoff(tmp_path, success=False)
    copied = root / "work/attempt/partitions/2024-01/attempt-1/inputs/runtime_state/content.bin"
    copied.parent.mkdir(parents=True)
    shutil.copyfile(source, copied)
    lifecycle.register(category="worker_state_input", source=copied, commit=commit,
                       files={"": next(iter(commit.files))})
    report = lifecycle.release_partition(checkpoint_committed=True)
    assert report["released_files"] == 2
    assert not source.exists() and not copied.exists()
    assert external.verify(commit.semantic_hash) == commit


@pytest.mark.parametrize("accepted,committed", [(False, True), (True, False)])
def test_partition_failure_preserves_working_copy(tmp_path, accepted, committed):
    _, source, _, _, lifecycle = _handoff(tmp_path, success=False)
    lifecycle.resources_accepted = accepted
    assert lifecycle.release_partition(checkpoint_committed=committed)["released_files"] == 0
    assert source.exists()


@pytest.mark.parametrize("block", ["resources", "checkpoint", "node_running", "worker", "pin", "lease", "active", "ancestor_pin", "replacement_missing", "replacement_corrupt", "extra_source"])
def test_unproven_or_protected_handoff_keeps_payload(tmp_path, block):
    root, source, external, commit, lifecycle = _handoff(tmp_path, success=block != "node_running", exited=block != "worker")
    if block == "resources":
        lifecycle.resources_accepted = False
    if block in {"pin", "lease", "active"}:
        (source.parent / ("." + block)).write_text("protected")
    if block == "ancestor_pin":
        (root / "work" / ".pin").write_text("protected")
    target = external.objects_root / commit.semantic_hash / next(iter(commit.files))
    if block == "replacement_missing":
        assert target.resolve().is_relative_to(tmp_path.resolve())
        target.unlink()
    if block == "replacement_corrupt":
        target.write_bytes(b"x" * target.stat().st_size)
    if block == "extra_source":
        directory = source.parent / "directory"
        directory.mkdir()
        (directory / "first").write_bytes(b"one")
        staging = external.prepare()
        shutil.copytree(directory, staging / "value")
        commit = external.commit(staging, artifact_name="value", artifact_type="fixture.output")
        lifecycle.handoffs.clear()
        lifecycle.register(category="worker_output", source=directory, commit=commit, files={"first": "value/first"})
        (directory / "second").write_bytes(b"two")
    report = lifecycle.release(checkpoint_committed=block != "checkpoint")
    assert source.is_file()
    assert report["released_bytes"] == 0
    assert report["items"][0].get("error") or report["items"][0]["protection_reasons"]


def test_delete_failure_does_not_change_success_or_recovery(tmp_path, monkeypatch):
    root, source, external, commit, lifecycle = _handoff(tmp_path)
    unlink = Path.unlink
    def busy(path, *args, **kwargs):
        if path == source:
            raise PermissionError("fixture busy")
        return unlink(path, *args, **kwargs)
    monkeypatch.setattr(Path, "unlink", busy)
    report = lifecycle.release(checkpoint_committed=True)
    assert report["released_bytes"] == 0 and "PermissionError" in report["items"][0]["error"]
    assert EventStore(root).replay().node_statuses["node"] == "succeeded"
    assert external.verify(commit.semantic_hash) == commit


def test_registration_rejects_input_and_other_attempt(tmp_path):
    root, source, _, commit, lifecycle = _handoff(tmp_path)
    for path in (root / "input-artifacts", root / "work/other/outputs/payload", tmp_path / "outside"):
        with pytest.raises(ValueError):
            lifecycle.register(category="worker_output", source=path, commit=commit, files={})
    with pytest.raises(ValueError):
        lifecycle.register(category="request_recovery", source=root / "request-recovery/other/data", commit=commit, files={})
    assert source.exists()


def _data_action(context):
    source = context.external_store.root.parent / "request-recovery" / context.node.node_id / "data"
    source.mkdir(parents=True, exist_ok=True)
    (source / "payload.bin").write_bytes(b"request-data" * 23)
    (source.parent / "partial-index.json").write_text("{}")
    staging = context.external_store.prepare()
    shutil.copytree(source, staging / "data")
    (staging / "result.json").write_text('{"status":"data_succeeded"}')
    return RuntimeNodeOutputs({port: RuntimeNodeValue.external(context.external_store.commit(
        staging if index == 0 else _copy_stage(context.external_store, source),
        artifact_name=port, artifact_type=kind))
        for index, (port, kind) in enumerate(context.node.output_types)})


def _copy_stage(external, source):
    staging = external.prepare()
    shutil.copytree(source, staging / "data")
    (staging / "result.json").write_text('{"status":"data_succeeded"}')
    return staging


def test_runtime_releases_request_copy_then_resumes_without_provider(tmp_path):
    from test_runtime_operator_dag import _execute_with_actions, _service
    from test_runtime_remediation_integration import _arguments
    root = tmp_path / "run"
    args = _arguments(root)
    args["actions"]["producer"] = _data_action
    record = _execute_with_actions(_service(), **args)
    assert record["status"] == "succeeded"
    assert not tuple((root / "request-recovery/producer/data").rglob("*.bin"))
    receipts = list((root / "work").glob("*/artifact-lifecycle.json"))
    assert sum(json.loads(path.read_text())["released_bytes"] for path in receipts) == len(b"request-data" * 23)
    def forbidden(context):
        raise AssertionError("恢复不得重新调用生产者")
    args["actions"] = {key: forbidden for key in args["actions"]}
    resumed = _execute_with_actions(_service(), **args, resume=True)
    assert resumed["status"] == "succeeded" and set(resumed["reused_nodes"]) == {"producer", "left_consumer", "right_consumer"}


def test_resource_rejection_keeps_request_copy_for_retry(tmp_path, monkeypatch):
    from research_pipeline.runtime import CheckpointStore, RuntimeWorkerError
    from test_runtime_operator_dag import _execute_with_actions, _service
    from test_runtime_remediation_integration import _arguments
    args = _arguments(tmp_path / "run")
    from dataclasses import replace
    args["dag"] = replace(args["dag"], nodes=tuple(
        replace(node, retry_policy=replace(node.retry_policy, retryable_codes=("resource_exceeded",)))
        if node.node_id == "producer" else node for node in args["dag"].nodes))
    args["actions"]["producer"] = _data_action
    original = CheckpointStore.commit_bytes
    def reject(store, **kwargs):
        def reject_resources():
            raise RuntimeWorkerError("fixture resource rejected", error_code="resource_exceeded")
        kwargs["before_publish"] = reject_resources
        return original(store, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(CheckpointStore, "commit_bytes", reject)
        with pytest.raises(RuntimeWorkerError):
            _execute_with_actions(_service(), **args)
    source = tmp_path / "run/request-recovery/producer/data/payload.bin"
    assert source.is_file()
    assert not tuple((tmp_path / "run/checkpoints").iterdir())
    monkeypatch.setattr(CheckpointStore, "commit_bytes", original)
    from test_generic_lifecycle import _patched_runtime_adapters
    with _patched_runtime_adapters(args["dag"], lambda context: args["actions"][context.node.node_id](context)):
        recovered = _service().retry_node(environment=None, node_id="producer", **{k: v for k, v in args.items() if k != "actions"})
    assert recovered["status"] == "succeeded" and not source.exists()


def test_gc_preview_bytes_reasons_and_apply_rechecks_protection(tmp_path):
    root = tmp_path / "gc"
    candidate = root / "cache/old"
    candidate.mkdir(parents=True)
    (candidate / "payload").write_bytes(b"cache")
    pinned = root / "cache/pinned"
    pinned.mkdir()
    (pinned / ".pin").touch()
    staging = root / "external-artifacts/.staging/failed"
    staging.mkdir(parents=True)
    (staging / "diagnostic").write_bytes(b"failed")
    (root / "input-artifacts").mkdir()
    plan = plan_artifact_gc(root, ttl_seconds=0, now_ns=10**20)
    assert sum(item.size_bytes for item in plan.candidates) == 5
    reasons = {item.relative_path: item.reasons for item in plan.protected}
    assert any(".pin" in reason for reason in reasons["cache/pinned"])
    assert "producer_activity_and_terminal_owner_evidence_required" in reasons["external-artifacts/.staging/failed"]
    from research_pipeline.cli.commands.operations_lifecycle import _execute
    preview = _execute(Namespace(command="gc", root=root, ttl_seconds=0, now_ns=10**20, apply=False))
    assert preview["candidate_bytes"] == 5 and preview["protected"]
    (candidate / ".lease").touch()
    with pytest.raises(ArtifactGcError, match="受到保护"):
        apply_artifact_gc(plan, root=root)
    assert candidate.exists() and staging.exists()


def test_runtime_owner_blocks_ttl_expired_checkpoint_staging(tmp_path):
    from research_pipeline.runtime.liveness import RuntimeLiveness
    root = tmp_path / "run"
    stage = root / "staging/attempt"
    stage.mkdir(parents=True)
    owner = RuntimeLiveness(root, run_id="run", phase="executing").start()
    try:
        plan = plan_artifact_gc(root, ttl_seconds=0, now_ns=10**20)
        assert not plan.candidates
        assert "runtime_owner_active" in plan.protected[0].reasons
    finally:
        owner.stop()
    plan = plan_artifact_gc(root, ttl_seconds=0, now_ns=10**20)
    assert "attempt_not_terminal" in plan.protected[0].reasons


def test_result_can_load_from_separate_location_after_payload_release(tmp_path, monkeypatch):
    import test_result_bundle as fixture_module
    from research_pipeline.results import load_result_context
    original_fixture = fixture_module._runtime_fixture
    released = []
    def fixture_with_release(path):
        run_root, result_root, object_root = original_fixture(path)
        external = ExternalArtifactStore(run_root / "external-artifacts")
        commit = external.verify(object_root.name)
        source = run_root / "work/fixture-worker/outputs/metrics.parquet"
        source.parent.mkdir(parents=True)
        shutil.copyfile(object_root / "statistics/metrics.parquet", source)
        events = EventStore(run_root)
        for status in ("pending", "admitted", "ready", "running", "succeeded"):
            events.append(fixture_module.HASH_A, "attempt_status_changed", {"status": status},
                command_id="worker-" + status, node_id="statistics", attempt_id="fixture-worker")
        lifecycle = AttemptArtifactLifecycle(run_root, "statistics", "fixture-worker", external)
        lifecycle.register(category="worker_output", source=source, commit=commit,
            files={"": "statistics/metrics.parquet"})
        lifecycle.resources_accepted = True
        released.append(lifecycle.release(checkpoint_committed=True))
        assert not source.exists()
        record_path = run_root / "operator-dag-run.json"
        record = json.loads(record_path.read_text())
        record["event_chain_head"] = events.replay().chain_head
        record_path.write_text(json.dumps(record))
        return run_root, result_root, object_root
    monkeypatch.setattr(fixture_module, "_runtime_fixture", fixture_with_release)
    fixture = tmp_path / "bundle"
    fixture.mkdir()
    run_root, result_root, _, bundle, directory, _ = fixture_module._finalize(fixture)
    assert released[0]["released_files"] == 1 and released[0]["released_bytes"] > 0
    copied_store = tmp_path / "delivery"
    shutil.copytree(result_root, copied_store)
    moved = copied_store / directory.relative_to(result_root)
    hidden_run = tmp_path / "unavailable-run"
    assert run_root.resolve().is_relative_to(tmp_path.resolve())
    run_root.rename(hidden_run)
    context = load_result_context(moved, result_store=copied_store)
    assert context.snapshot.bundle == bundle
    metric, = context.metrics
    assert metric.metric_ref == "data.row_count@1.0.0"
    assert metric.value == 1.25


def test_external_staging_owner_ends_before_gc_can_isolate(tmp_path):
    from research_pipeline.runtime.artifact_lifecycle import external_staging_started
    from research_pipeline.runtime.liveness import RuntimeLiveness
    root = tmp_path / "run"
    external = ExternalArtifactStore(root / "external-artifacts")
    lifecycle = AttemptArtifactLifecycle(root, "node", "attempt", external)
    _events(root, success=False)
    owner = RuntimeLiveness(root, run_id="run", phase="executing").start()
    try:
        with lifecycle.external_staging_scope():
            stage = external.prepare()
            external_staging_started(stage)
            (stage / "payload").write_bytes(b"failed-staging")
            plan = plan_artifact_gc(root, ttl_seconds=0, now_ns=10**20)
            assert not plan.candidates
            protection = next(item for item in plan.protected if item.category == "external_staging")
            assert "external_producer_active" in protection.reasons
        plan = plan_artifact_gc(root, ttl_seconds=0, now_ns=10**20)
        assert not plan.candidates
        events = EventStore(root)
        events.append("run", "attempt_status_changed", {"status": "failed"}, command_id="attempt-failed", node_id="node", attempt_id="attempt")
        events.append("run", "node_status_changed", {"status": "retryable_failed"}, command_id="node-failed", node_id="node")
    finally:
        owner.stop()
    plan = plan_artifact_gc(root, ttl_seconds=0, now_ns=10**20)
    assert [(item.category, item.size_bytes) for item in plan.candidates] == [("external_staging", len(b"failed-staging"))]
    assert stage.resolve().is_relative_to(tmp_path.resolve())
    quarantined = apply_artifact_gc(plan, root=root)
    assert not stage.exists()
    assert (root / quarantined[0] / "payload").read_bytes() == b"failed-staging"


@pytest.mark.parametrize("business_failure", [False, True])
def test_real_external_hook_bookkeeping_failure_preserves_commit_outcome(tmp_path, monkeypatch, business_failure):
    root = tmp_path / "run"
    external = ExternalArtifactStore(root / "external-artifacts")
    lifecycle = AttemptArtifactLifecycle(root, "node", "attempt", external)
    def cannot_finish(stage):
        raise OSError("fixture owner update blocked")
    monkeypatch.setattr(lifecycle, "_finish_external_staging", cannot_finish)
    with lifecycle.external_staging_scope():
        stage = external.prepare()
        owner_path = external.root / ".staging-owners" / stage.name
        assert (owner_path / ".active").is_file()
        if business_failure:
            with pytest.raises(RuntimeIntegrityError, match="不能提交空目录"):
                external.commit(stage, artifact_name="value", artifact_type="fixture.output")
            assert stage.is_dir()
        else:
            (stage / "payload").write_bytes(b"successful")
            commit = external.commit(stage, artifact_name="value", artifact_type="fixture.output")
            assert external.verify(commit.semantic_hash) == commit
    assert lifecycle.staging_errors
    assert (owner_path / ".active").is_file()


def test_checkpoint_publication_interruption_keeps_request_copy_and_resumes(tmp_path, monkeypatch):
    from test_runtime_operator_dag import _execute_with_actions, _service
    from test_runtime_remediation_integration import _arguments
    args = _arguments(tmp_path / "run")
    args["actions"]["producer"] = _data_action
    append_event = EventStore.append
    def interrupt(events, run_id, kind, payload, **kwargs):
        if (
            kind == "attempt_status_changed"
            and payload["status"] == "succeeded"
            and kwargs.get("node_id") == "producer"
        ):
            raise SystemExit("fixture stop after checkpoint publication")
        return append_event(events, run_id, kind, payload, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(EventStore, "append", interrupt)
        with pytest.raises(SystemExit, match="after checkpoint"):
            _execute_with_actions(_service(), **args)
    root = tmp_path / "run"
    source = root / "request-recovery/producer/data/payload.bin"
    assert source.exists()
    markers = {p: p.read_bytes() for p in (root / "checkpoints").rglob("COMMITTED")}
    assert markers
    def forbidden(context):
        raise AssertionError("已提交 producer 不得重新执行")
    args["actions"]["producer"] = forbidden
    recovered = _execute_with_actions(_service(), **args, resume=True)
    assert recovered["status"] == "succeeded" and "producer" in recovered["reused_nodes"]
    assert source.exists()
    assert all(path.read_bytes() == content for path, content in markers.items())
