"""资源超限的已测数值经事件和异常包装完整交付。"""
import json
from types import SimpleNamespace

import pytest

from research_pipeline.runtime import EventStore, ResourceBudget, RuntimeWorkerError
from research_pipeline.runtime.diagnostics import (
    read_finalize_status, safe_error_summary, write_finalize_status,
)
from research_pipeline.runtime.resource_governor import _require_sampled_resources
from research_pipeline.runtime.resource_governor import ResourceVector


@pytest.mark.parametrize("dimension,actual,limit", [
    ("memory_bytes", 5664579584, 2147483648),
    ("temp_bytes", 1817, 0),
    ("process_slots", 3, 1),
    ("wall_milliseconds", 1001, 1000),
])
def test_sampled_resource_excess_survives_summary_and_runtime_wrapper(dimension, actual, limit):
    sampler = SimpleNamespace(
        measurement_status="available", peak_rss_bytes=0,
        peak_scratch_bytes=0, max_processes=1, wall_milliseconds=0,
    )
    attribute = {"memory_bytes": "peak_rss_bytes", "temp_bytes": "peak_scratch_bytes",
                 "process_slots": "max_processes", "wall_milliseconds": "wall_milliseconds"}[dimension]
    setattr(sampler, attribute, actual)
    budget = ResourceBudget(2147483648, 1, 0, 1)
    reservation = ResourceVector(2147483648, 1, 0, 1)
    with pytest.raises(RuntimeWorkerError) as caught:
        _require_sampled_resources(sampler, budget=budget, reservation=reservation)
    expected = {"code": "resource_exceeded", "exceeded": {dimension: {"actual": actual, "limit": limit}}}
    assert caught.value.failure_payload == expected
    summary = safe_error_summary(caught.value, default_error_code="operator_execution_failed")
    wrapped = RuntimeWorkerError(
        "operator 节点执行失败: bars_1m", error_code=summary["error_code"],
        failure_payload=caught.value.failure_payload,
    )
    assert safe_error_summary(wrapped, default_error_code="operator_execution_failed")["failure_context"] == expected


def test_resource_context_round_trips_event_and_finalize_summary(tmp_path):
    payload = {"code": "resource_exceeded", "exceeded": {
        "memory_bytes": {"actual": 5664579584, "limit": 2147483648},
        "temp_bytes": {"actual": 1817, "limit": 0},
        "process_slots": {"actual": 3, "limit": 1},
        "wall_milliseconds": {"actual": 1001, "limit": 1000},
    }}
    error = RuntimeWorkerError("节点资源使用超过执行预算或租约", error_code="resource_exceeded", failure_payload=payload)
    summary = safe_error_summary(error, default_error_code="operator_execution_failed")
    EventStore(tmp_path).append(
        "run", "diagnostic", summary, command_id="bars:diagnostic", node_id="bars_1m",
    )
    diagnostic = EventStore(tmp_path).read_events()[0]
    assert diagnostic.payload["failure_context"] == payload
    assert json.loads(json.dumps(summary))["failure_context"] == payload
    write_finalize_status(tmp_path, status="pending")
    write_finalize_status(tmp_path, status="failed", error=summary)
    assert read_finalize_status(tmp_path)["error"]["failure_context"] == payload


def test_data_plane_context_remains_supported_without_runtime_or_database():
    payload = {
        "contract_version": "data-plane-request-failure-v1", "request_status": "opened",
        "request_id": "prices", "dataset_id": "daily", "binding_id": "daily.local.v1",
        "object_name": "daily_prices", "provider": "duckdb",
        "output_budget": {"max_rows": 100, "max_bytes": 1024, "batch_size": 10},
        "execution_budget": {"memory_bytes": 1024, "temp_bytes": 0, "cpu_slots": 1},
        "completed_request_ids": [], "underlying_exception_type": "OutOfMemoryException",
    }
    error = RuntimeWorkerError("请求执行失败", failure_payload=payload)
    assert safe_error_summary(error, default_error_code="operator_execution_failed")["failure_context"] == payload


@pytest.mark.parametrize("request_failure", [False, True])
def test_failed_run_recommendation_distinguishes_resource_and_request_context(tmp_path, request_failure):
    from research_pipeline.application.runtime_lifecycle import _recommend_action

    context = (
        {"contract_version": "data-plane-request-failure-v1", "request_id": "prices", "object_name": "daily_prices"}
        if request_failure else
        {"code": "resource_exceeded", "exceeded": {"memory_bytes": {"actual": 5664579584, "limit": 2147483648}}}
    )
    action, reason, _ = _recommend_action(
        root=tmp_path, dag=SimpleNamespace(topological_order=lambda: ("bars",)),
        run_status="failed", nodes={"bars": {
            "status": "exhausted", "retryable_codes": (),
            "last_error": {"error_code": "resource_exceeded", "failure_context": context},
        }},
        finalize={"status": "unknown"}, identity_issue=None, result_store=None,
    )
    assert action == "readmit-new-run"
    if request_failure:
        assert "data-plane request prices / daily_prices" in reason
    else:
        assert "data-plane request" not in reason
        assert "None" not in reason
        assert "终态节点 bars" in reason


@pytest.mark.parametrize("change", [
    "unknown_dimension", "empty", "extra_context", "extra_usage", "boolean",
    "float", "negative_limit", "not_exceeded", "missing_limit", "wrong_code",
])
def test_resource_summary_rejects_unsupported_or_invalid_context(change):
    payload = {"code": "resource_exceeded", "exceeded": {"memory_bytes": {"actual": 3, "limit": 2}}}
    usage = payload["exceeded"]["memory_bytes"]
    if change == "unknown_dimension":
        payload["exceeded"]["unknown"] = {"actual": 3, "limit": 2}
    elif change == "empty":
        payload["exceeded"] = {}
    elif change == "extra_context":
        payload["path"] = "unrelated"
    elif change == "extra_usage":
        usage["note"] = "unrelated"
    elif change == "boolean":
        usage["actual"] = True
    elif change == "float":
        usage["actual"] = 3.5
    elif change == "negative_limit":
        usage["limit"] = -1
    elif change == "not_exceeded":
        usage["actual"] = 2
    elif change == "missing_limit":
        del usage["limit"]
    else:
        payload["code"] = "other"
    error = RuntimeWorkerError("节点资源失败", error_code="resource_exceeded", failure_payload=payload)
    summary = safe_error_summary(error, default_error_code="operator_execution_failed")
    assert "failure_context" not in summary
    assert summary["error_code"] == "resource_exceeded"
