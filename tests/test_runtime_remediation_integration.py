"""依赖正式 manifest 的运行组集成回归。"""
from dataclasses import replace

import pytest

from research_pipeline.runtime import (
    DagSpec, Edge, EventStore, ExecutionMode, RuntimeNodeOutputs, RuntimeNodeValue,
    RuntimeIntegrityError, RuntimeWorkerError, RetryPolicy,
)
from research_pipeline.runtime.failed_run_reuse import prepare_failed_run_reuse
from research_pipeline.runtime.liveness import RuntimeLiveness
from research_pipeline.runtime.operator_runtime import RuntimeCompletionMetadata
from test_runtime_operator_dag import _service, _multi_output_dag, _execute_with_actions


CLOCK = "2026-07-18T00:00:00+08:00"


def _arguments(tmp_path, *, renamed=False):
    original = _multi_output_dag()
    names = {node.node_id: node.node_id for node in original.nodes}
    if renamed:
        names.update(left_consumer="z_short", right_consumer="a_long")
    dag = replace(
        original,
        nodes=tuple(replace(node, node_id=names[node.node_id]) for node in reversed(original.nodes)),
        edges=tuple(replace(edge, source_node=names[edge.source_node], target_node=names[edge.target_node]) for edge in original.edges),
    )
    def producer(context):
        return RuntimeNodeOutputs({
            port: RuntimeNodeValue.inline(name=port, artifact_type=kind, content=b"data")
            for port, kind in context.node.output_types
        })
    def feature(lookback):
        def execute(context):
            value = RuntimeNodeValue.inline(name="features", artifact_type="research.feature-set.v1", content=str(lookback * 2).encode())
            return RuntimeNodeOutputs(
                {"features": value},
                completion_metadata=RuntimeCompletionMetadata(
                    artifact_hashes={"features": value.artifact_ref.content_hash},
                    counts={"lookback": lookback},
                ),
            )
        return execute
    return dict(
        dag=dag, actions={"producer": producer, names["left_consumer"]: feature(5), names["right_consumer"]: feature(20)},
        run_root=tmp_path, project_id="fixture", root_seed=7, fixed_clock=CLOCK,
    )


def test_same_feature_nodes_keep_values_when_renamed_and_reordered(tmp_path):
    service = _service()
    original = _execute_with_actions(service, **_arguments(tmp_path / "original"))
    renamed = _execute_with_actions(service, **_arguments(tmp_path / "renamed", renamed=True))
    assert original["status"] == renamed["status"] == "succeeded"
    assert sorted(original["completion_metadata"]["artifact_hashes"].values()) == sorted(renamed["completion_metadata"]["artifact_hashes"].values())
    assert original["node_completion_metadata"]["left_consumer"]["counts"] == {"lookback": 5}
    assert original["node_completion_metadata"]["right_consumer"]["counts"] == {"lookback": 20}


@pytest.mark.parametrize("failure", ["merge", "record"])
def test_completion_failure_does_not_commit_success(tmp_path, monkeypatch, failure):
    service = _service()
    args = _arguments(tmp_path)
    with monkeypatch.context() as patch:
        if failure == "merge":
            def fail(_values):
                raise RuntimeIntegrityError("模拟元数据合并失败")
            patch.setattr(RuntimeCompletionMetadata, "merge", fail)
        else:
            original_write = service._write_record
            def write(path, payload):
                if payload.get("status") == "succeeded":
                    raise OSError("模拟收尾落盘失败")
                original_write(path, payload)
            patch.setattr(service, "_write_record", write)
        with pytest.raises((RuntimeIntegrityError, OSError)):
            _execute_with_actions(service, **args)
    assert EventStore(tmp_path).replay().run_status == "running"
    recovered = _execute_with_actions(service, **args, resume=True)
    assert recovered["status"] == "succeeded"
    assert set(recovered["reused_nodes"]) == {node.node_id for node in args["dag"].nodes}


@pytest.mark.parametrize("interrupted_status", ["created", "planned"])
def test_startup_interrupt_resumes_once(tmp_path, monkeypatch, interrupted_status):
    service = _service()
    args = _arguments(tmp_path)
    original_status = service._status
    def interrupt(*pos, **kw):
        event = original_status(*pos, **kw)
        if pos[2:4] == ("run", interrupted_status):
            raise OSError("模拟启动中断")
        return event
    with monkeypatch.context() as patch:
        patch.setattr(service, "_status", interrupt)
        with pytest.raises(OSError, match="启动中断"):
            _execute_with_actions(service, **args)
    assert EventStore(tmp_path).replay().run_status == interrupted_status
    _execute_with_actions(service, **args, resume=True)
    before = EventStore(tmp_path).read_events()
    _execute_with_actions(service, **args, resume=True)
    assert EventStore(tmp_path).read_events() == before
    attempts = [event for event in before if event.kind == "attempt_status_changed" and event.payload["status"] == "pending"]
    assert len(attempts) == 3


def test_active_owner_cannot_modify_events_or_start_worker(tmp_path):
    service = _service()
    args = _arguments(tmp_path)
    owner = RuntimeLiveness(tmp_path, run_id="active", phase="executing").start()
    try:
        with pytest.raises(RuntimeIntegrityError, match="owner"):
            _execute_with_actions(service, **args, resume=True)
        assert EventStore(tmp_path).read_events() == ()
    finally:
        owner.stop()
    assert _execute_with_actions(service, **args)["status"] == "succeeded"


@pytest.mark.parametrize("recovery_mode", ["rerun", "failed_reuse"])
def test_failed_branch_does_not_require_unstarted_sibling_checkpoint(tmp_path, recovery_mode):
    service = _service()
    args = _arguments(tmp_path / "parent")
    nodes = tuple(replace(node, retry_policy=RetryPolicy(1, ("operator_execution_failed",))) for node in args["dag"].nodes)
    final = replace(nodes[1], node_id="final", input_types=(("left", "research.feature-set.v1"), ("right", "research.feature-set.v1")))
    dag = DagSpec(args["dag"].dag_id, (*nodes, final), (*args["dag"].edges,
        Edge("left_consumer", "features", "final", "left", "research.feature-set.v1"),
        Edge("right_consumer", "features", "final", "right", "research.feature-set.v1")))
    args["dag"] = dag
    def fail(_context):
        raise ValueError("模拟左分支失败")
    args["actions"]["left_consumer"] = fail
    with pytest.raises(RuntimeWorkerError):
        _execute_with_actions(service, **args)
    projection = EventStore(args["run_root"]).replay()
    assert projection.node_statuses.get("right_consumer") is None
    target = tmp_path / "child"
    common = dict(dag=dag, project_id="fixture", root_seed=7, fixed_clock=CLOCK, mode=ExecutionMode.DETERMINISTIC_SERIAL)
    if recovery_mode == "rerun":
        plan = service.prepare_rerun_from(**common, parent_run_root=args["run_root"], child_run_root=target, node_id="left_consumer")
    else:
        plan = prepare_failed_run_reuse(**common, service=service, source_run_root=args["run_root"], target_run_root=target)
    assert plan["reuse_nodes"] == ["producer"]
    assert set(plan["recompute_nodes"]) == {"left_consumer", "right_consumer", "final"}

@pytest.mark.parametrize("measurement_available", [True, False])
@pytest.mark.parametrize("retry_allowed", [False, True])
def test_final_resource_sample_failure_cannot_publish_checkpoint(tmp_path, monkeypatch, measurement_available, retry_allowed):
    from research_pipeline.runtime import node_attempt_executor
    from research_pipeline.runtime.resource_governor import ResourceVector
    from research_pipeline.runtime.resource_pool import ResourceGovernor, ResourceGovernorConfig

    class FinalSample:
        peak_rss_bytes = 1
        peak_scratch_bytes = 0
        max_processes = 1
        wall_milliseconds = 1
        measurement_status = "available"

        def __init__(self, _root, *, additional_scratch_roots=()):
            assert len(additional_scratch_roots) == 1

        def __enter__(self):
            return self

        def __exit__(self, *_):
            if measurement_available:
                self.peak_rss_bytes = 2 * 1024 * 1024
            else:
                self.measurement_status = "measurement_unavailable"

    from research_pipeline.runtime import CheckpointStore

    monkeypatch.setenv("QUANTWITNESS_STRICT_AUDIT", "1")
    verified = []
    original_verify = CheckpointStore._verify_content
    def verify(directory, node_execution_id):
        result = original_verify(directory, node_execution_id)
        assert directory.parent.name == "staging"
        assert not (directory / "COMMITTED").exists()
        verified.append(result)
        return result
    monkeypatch.setattr(CheckpointStore, "_verify_content", staticmethod(verify))
    original_exit = FinalSample.__exit__
    def final_sample(sampler, *args):
        assert verified, "最终采样必须覆盖 staging 内的 checkpoint 内容复验"
        original_exit(sampler, *args)
    monkeypatch.setattr(FinalSample, "__exit__", final_sample)
    monkeypatch.setattr(node_attempt_executor, "ResourceUsageSampler", FinalSample)
    service = _service()
    service.resource_governor = ResourceGovernor(ResourceGovernorConfig(
        tmp_path / "resource-state", ResourceVector(1024 * 1024, 1, 1024 * 1024, 1),
    ))
    service.resource_timeout_seconds = 1.0
    args = _arguments(tmp_path / "run")
    failure_code = "resource_exceeded" if measurement_available else "resource_measurement_unavailable"
    if retry_allowed:
        args["dag"] = replace(args["dag"], nodes=tuple(
            replace(node, retry_policy=RetryPolicy(2, (failure_code,)))
            for node in args["dag"].nodes
        ))
    with pytest.raises(RuntimeWorkerError) as caught:
        _execute_with_actions(service, **args)
    assert caught.value.error_code == ("resource_exceeded" if measurement_available else "resource_measurement_unavailable")
    snapshot = service.resource_governor.snapshot()
    assert snapshot["requests"] == []
    assert snapshot["leases"]
    assert all(
        lease["status"] == "released"
        and lease["release_reason"] == "released"
        and lease["released_at"]
        for lease in snapshot["leases"]
    )
    events = EventStore(args["run_root"]).read_events()
    assert not any(event.kind == "checkpoint_committed" for event in events)
    assert not list((args["run_root"] / "checkpoints").iterdir())
    assert EventStore(args["run_root"]).replay().run_status == ("paused" if retry_allowed else "failed")
    error = next(event.payload for event in events if event.kind == "diagnostic")
    assert error["error_code"] == ("resource_exceeded" if measurement_available else "resource_measurement_unavailable")
    if retry_allowed:
        from test_runtime_operator_dag import _retry_with_actions
        monkeypatch.setattr(FinalSample, "__exit__", lambda *_args: None)
        result = _retry_with_actions(service, **args, node_id="producer")
        assert result["status"] == "succeeded"
        snapshot = service.resource_governor.snapshot()
        assert snapshot["requests"] == []
        assert all(
            lease["status"] == "released"
            and lease["release_reason"] == "released"
            and lease["released_at"]
            for lease in snapshot["leases"]
        )
        projection = EventStore(args["run_root"]).replay()
        assert projection.attempt_statuses["producer-attempt-1"] == "failed"
        assert projection.attempt_statuses["producer-attempt-2"] == "succeeded"


def test_saved_success_record_without_terminal_event_can_resume(tmp_path, monkeypatch):
    import json
    service = _service()
    args = _arguments(tmp_path)
    original_append = EventStore.append
    def interrupt(store, *pos, **kw):
        if kw.get("command_id") == "run:succeeded":
            original_callback = kw["before_append"]
            def after_record(event):
                original_callback(event)
                raise OSError("模拟成功记录之后事件之前中断")
            kw["before_append"] = after_record
        return original_append(store, *pos, **kw)
    with monkeypatch.context() as patch:
        patch.setattr(EventStore, "append", interrupt)
        with pytest.raises(OSError, match="事件之前"):
            _execute_with_actions(service, **args)
    assert json.loads((tmp_path / "operator-dag-run.json").read_text(encoding="utf-8"))["status"] == "succeeded"
    assert EventStore(tmp_path).replay().run_status == "running"
    def reject_recompute(_context):
        pytest.fail("收尾恢复不应重算已经提交的节点")
    args["actions"] = dict.fromkeys(args["actions"], reject_recompute)
    result = _execute_with_actions(service, **args, resume=True)
    assert result["status"] == EventStore(tmp_path).replay().run_status == "succeeded"
    assert result["event_chain_head"] == EventStore(tmp_path).replay().chain_head
    assert len(result["reused_nodes"]) == len(args["dag"].nodes)


def test_runtime_preserves_explicit_call_owner_for_finalize(tmp_path):
    from research_pipeline.runtime.liveness import read_runtime_liveness, runtime_owner_alive
    service = _service()
    owner = RuntimeLiveness(tmp_path, run_id=None, phase="starting").start()
    try:
        result = _execute_with_actions(service, **_arguments(tmp_path), owner=owner)
        assert read_runtime_liveness(tmp_path)["run_id"] == result["run_id"]
        assert runtime_owner_alive(read_runtime_liveness(tmp_path))
        owner.update("finalizing")
        with pytest.raises(RuntimeIntegrityError, match="owner"):
            _execute_with_actions(service, **_arguments(tmp_path), resume=True)
    finally:
        owner.stop()
    assert _execute_with_actions(service, **_arguments(tmp_path), resume=True)["status"] == "succeeded"


def test_strict_failed_reuse_executes_only_changed_validity(tmp_path):
    service = _service()
    args = _arguments(tmp_path / "parent")
    nodes = tuple(replace(node, pure=False, cacheable=False) for node in args["dag"].nodes)
    final = replace(
        nodes[1], node_id="validity", retry_policy=RetryPolicy(1, ()),
        input_types=(("left", "research.feature-set.v1"), ("right", "research.feature-set.v1")),
    )
    dag = DagSpec("source-with-validity", (*nodes, final), (*args["dag"].edges,
        Edge("left_consumer", "features", "validity", "left", "research.feature-set.v1"),
        Edge("right_consumer", "features", "validity", "right", "research.feature-set.v1"),
    ))
    args["dag"] = dag

    def fail(_context):
        raise ValueError("有效性合同不满足")

    args["actions"]["validity"] = fail
    with pytest.raises(RuntimeWorkerError):
        _execute_with_actions(service, **args)
    source_events = EventStore(args["run_root"]).read_events()
    target = tmp_path / "child"
    changed = replace(dag, name="target-with-validity", nodes=(*nodes, replace(final, configuration_hash="a" * 64)))
    plan = prepare_failed_run_reuse(
        service=service, dag=changed, source_run_root=args["run_root"], target_run_root=target,
        project_id="fixture", root_seed=7, fixed_clock=CLOCK,
        mode=ExecutionMode.DETERMINISTIC_SERIAL,
        required_node_ids=("left_consumer", "right_consumer"),
    )
    calls = []

    def forbid(_context):
        raise AssertionError("已成功节点不得回退执行")

    def final_output(context):
        calls.append(context.node.node_id)
        return RuntimeNodeOutputs.single(RuntimeNodeValue.inline(
            name="features", artifact_type="research.feature-set.v1", content=b"valid",
        ))

    child = dict(
        dag=changed, actions={"producer": forbid, "left_consumer": forbid, "right_consumer": forbid, "validity": final_output},
        run_root=target, project_id="fixture", root_seed=7, fixed_clock=CLOCK,
        parent_run_id=plan["parent_run_id"], rerun_from_node=plan["rerun_from_node"],
        recovery_plan_hash=plan["recovery_plan_hash"],
    )
    result = _execute_with_actions(service, **child)
    assert result["status"] == "succeeded"
    assert set(result["reused_nodes"]) == {"producer", "left_consumer", "right_consumer"}
    assert calls == ["validity"]
    assert EventStore(args["run_root"]).read_events() == source_events
    _execute_with_actions(service, **child, resume=True)
    assert calls == ["validity"]
