"""串行模型在候选交接处消费累计资源峰值，不连接数据库。"""
from types import SimpleNamespace

import pytest

from research_pipeline.runtime import walk_forward_model_execution as model
from research_pipeline.runtime.contracts import ResourceBudget
from research_pipeline.runtime.errors import RuntimeWorkerError
from research_pipeline.runtime.operator_runtime import RuntimeNodeContext
from research_pipeline.runtime.resource_governor import ResourceVector, _require_sampled_resources
from test_model_fit_parallel import _prepare_split, _deny_database


@pytest.mark.parametrize("stop_at,completed", [(1, 0), (2, 0), (3, 1), (4, 1)])
def test_serial_stops_before_next_candidate_or_before_fit(tmp_path, monkeypatch, stop_at, completed):
    _, parameters = _prepare_split(tmp_path)
    monkeypatch.setattr(model, "model_dependency_preflight", lambda *a, **k: {"preflight_hash": "a" * 64})
    fitted = []

    def fit(*args, **kwargs):
        fitted.append(1)
        return {"fit_scope_ref": kwargs["fit_scope_ref"]}

    checks = []
    error = RuntimeWorkerError("累计内存峰值超限", error_code="resource_exceeded")

    def check():
        checks.append(1)
        if len(checks) == stop_at:
            raise error

    monkeypatch.setattr(model, "fit_bundle", fit)
    with pytest.raises(RuntimeWorkerError) as caught:
        model.execute_model_fit_artifact(
            split_root=tmp_path / "split", parameters=parameters,
            output_root=tmp_path / "fit", root_seed=7, max_memory_bytes=128 * 1024**2,
            resource_check=check,
        )
    assert caught.value is error
    assert len(fitted) == completed
    assert not (tmp_path / "fit/artifact-metadata.json").exists()


def test_context_uses_historical_peak_without_resetting_sampler(tmp_path):
    budget = ResourceBudget(100, 1, None, 0)
    sampler = SimpleNamespace(measurement_status="available", peak_rss_bytes=101,
                              peak_scratch_bytes=0, max_processes=1, wall_milliseconds=0)
    reservation = ResourceVector(100, 1, None, 1)
    context = RuntimeNodeContext(
        node=None, inputs={}, work_dir=tmp_path, external_store=None, root_seed=7,
        fixed_clock="2026-11-03T00:00:00Z", effective_resource_budget=budget,
        resource_governor=None, resource_lease=None,
        resource_check=lambda: _require_sampled_resources(sampler, budget=budget, reservation=reservation),
    )
    for _ in range(2):
        with pytest.raises(RuntimeWorkerError) as caught:
            context.check_resources()
        assert caught.value.error_code == "resource_exceeded"
        assert sampler.peak_rss_bytes == 101


def test_context_without_sampler_still_checks_deadline(tmp_path):
    context = RuntimeNodeContext(
        node=None, inputs={}, work_dir=tmp_path, external_store=None, root_seed=7,
        fixed_clock="2026-11-03T00:00:00Z", effective_resource_budget=ResourceBudget(100, 1, None, 1),
        resource_governor=None, resource_lease=None, attempt_deadline_monotonic=0,
    )
    with pytest.raises(RuntimeWorkerError) as caught:
        context.check_resources()
    assert caught.value.error_code == "heartbeat_timeout"


def test_fit_adapter_passes_context_check_without_serializing_it(tmp_path, monkeypatch):
    from research_pipeline.runtime.adapters import model as adapter

    check = lambda: None
    context = SimpleNamespace(
        node_context=SimpleNamespace(parallel_workers=1, process_slots=1,
            attempt_deadline_monotonic=None, check_resources=check),
        effective_resource_budget=ResourceBudget(100, 1, None, 0), work_dir=tmp_path,
    )
    calls = []
    monkeypatch.setattr(adapter, "_input_external_root", lambda *a: tmp_path)
    monkeypatch.setattr(adapter, "_parameters", lambda *a: {})
    monkeypatch.setattr(adapter, "_environment", lambda *a: SimpleNamespace(root_seed=7))
    def execute(context, executor, **kwargs):
        calls.append(kwargs)
        return {}, "output"
    monkeypatch.setattr(adapter, "_factor_external_result", execute)
    assert adapter.execute_research_model_fit_v2(context) == "output"
    assert calls[0]["resource_check"] is check
