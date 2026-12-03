"""静态因果上下文握手只交付一次，动态消息保持窗口与预算隔离。"""
from dataclasses import replace
import json

import pytest

from research_pipeline.extensions import ProjectOperatorContext, ParameterSpec, ParameterType
from research_pipeline.extensions.project_bundle import _freeze_payload
from research_pipeline.runtime.causal_worker_session import CausalWorkerSession, SESSION_BATCH_VERSION
from research_pipeline.runtime.errors import RuntimeIntegrityError
from research_pipeline.runtime.project_operator_worker import _expand_session_task


def _parameters():
    return _freeze_payload({"worker_lifecycle": "stateless_session",
        "selection_context": {"universe_by_date": {str(day): [f"S{code}" for code in range(60)] for day in range(241)}},
        "causal_plan": {"kind": "feature", "sources": [{"port": "bars"}], "work_items": []}})


def _task(parameters, index):
    plan = _freeze_payload({**parameters["causal_plan"], "work_items": [{"key_rows": [[str(index)]]}]})
    return {"runtime_identity": {"implementation_id": "implementation"}, "contract_version": "full-task",
        "context": {"project_id": "project", "run_id": "run", "node_id": "node", "attempt_id": "attempt",
                    "fixed_clock": "2026-01-01T00:00:00+08:00", "root_seed": 0,
                    "parameters": _freeze_payload({**parameters, "causal_plan": plan}),
                    "effective_resource_budget": {"memory_bytes": 1}},
        "inputs": [], "outputs": [], "state_input": None,
        "causal_context": {"plan": plan, "inherited_lineage": [], "source_timezones": {}, "partition_identities": {}}}


@pytest.mark.parametrize("count", [12, 241])
def test_static_payload_is_normalized_and_transferred_once(tmp_path, monkeypatch, count):
    import research_pipeline.runtime.causal_worker_session as helper
    original = helper.validate_parameters
    calls = []
    def validate(*args):
        calls.append(1)
        return original(*args)
    monkeypatch.setattr(helper, "validate_parameters", validate)
    specs = tuple(ParameterSpec(name, ParameterType.JSON) for name in _parameters())
    parameters = _parameters()
    sizes, full_sizes = [], []
    session = CausalWorkerSession(tmp_path / "session")
    for index in range(count):
        task = _task(parameters, index)
        normalized = session.normalize_parameters(task["context"]["parameters"], specs)
        assert normalized["selection_context"] is session.normalized_parameters["selection_context"]
        full = helper._thaw_payload(task)
        wire = session.wire_task(task)
        sizes.append(len(json.dumps(wire)))
        full_sizes.append(len(json.dumps(full)))
        assert wire["contract_version"] == ("full-task" if index == 0 else SESSION_BATCH_VERSION)
        if index == 0:
            worker = {"static_task": {**full, "context": {**full["context"], "parameters": _freeze_payload(full["context"]["parameters"])}}}
        else:
            expanded = _expand_session_task(wire, worker)
            assert expanded["context"]["parameters"]["selection_context"] is worker["static_task"]["context"]["parameters"]["selection_context"]
            assert expanded["causal_context"]["plan"]["work_items"][0]["key_rows"][0][0] == str(index)
    assert len(calls) == 1
    assert max(sizes[1:]) < 400
    assert sum(sizes) < sum(full_sizes) / (count / 2)
    print(f"batches={count} full_bytes={sum(full_sizes)} wire_bytes={sum(sizes)} parameter_validations={len(calls)}")


@pytest.mark.parametrize("changed", ["parameter", "source", "implementation", "seed"])
def test_session_rejects_changed_static_binding(tmp_path, changed):
    parameters = _parameters()
    task = _task(parameters, 0)
    session = CausalWorkerSession(tmp_path / "session")
    session.wire_task(task)
    other = _task(parameters, 1)
    if changed == "parameter":
        other["context"]["parameters"] = {**other["context"]["parameters"], "selection_context": {"different": True}}
    elif changed == "source":
        other["causal_context"]["partition_identities"] = {"bars": {"month": ["changed"]}}
    elif changed == "implementation":
        other["runtime_identity"] = {"implementation_id": "changed"}
    else:
        other["context"]["root_seed"] = 1
    with pytest.raises(RuntimeIntegrityError, match="冻结输入发生变化"):
        session.wire_task(other)


def test_context_shares_frozen_static_and_isolates_mutable_input():
    raw = {"nested": {"values": [1, 2]}}
    context = ProjectOperatorContext("project", "run", "node", "attempt", "2026-01-01T00:00:00+08:00", 0, raw)
    raw["nested"]["values"].append(3)
    assert context.parameters["nested"]["values"] == (1, 2)
    updated = replace(context, parameters={**context.parameters, "causal_plan": {"work_items": []}})
    assert updated.parameters["nested"] is context.parameters["nested"]
    with pytest.raises(TypeError):
        updated.parameters["nested"]["values"] = (9,)


def test_same_mutable_parameter_object_is_compared_after_nested_change(tmp_path):
    from research_pipeline.extensions.project_bundle import _thaw_payload
    parameters = _thaw_payload(_parameters())
    specs = tuple(ParameterSpec(name, ParameterType.JSON) for name in parameters)
    session = CausalWorkerSession(tmp_path / "session")
    session.normalize_parameters(parameters, specs)
    parameters["selection_context"]["universe_by_date"]["0"].append("changed")
    with pytest.raises(RuntimeIntegrityError, match="冻结输入发生变化"):
        session.normalize_parameters(parameters, specs)


def test_session_batch_rejects_static_fields_and_missing_handshake():
    task = {"contract_version": SESSION_BATCH_VERSION, "work_items": [],
            "effective_resource_budget": {}, "state_input": None, "inherited_lineage": []}
    with pytest.raises(ValueError, match="session_batch_invalid"):
        _expand_session_task(task, {})
    with pytest.raises(ValueError, match="session_batch_invalid"):
        _expand_session_task({**task, "parameters": {"changed": True}}, {"static_task": {}})


@pytest.mark.parametrize("before,after", [(1, True), (1, 1.0), (0.0, -0.0)])
def test_static_scalar_type_and_signed_zero_changes_are_rejected(tmp_path, before, after):
    from research_pipeline.extensions.project_bundle import _thaw_payload
    parameters = _thaw_payload(_parameters())
    parameters["selection_context"] = {"lookback": before}
    specs = tuple(ParameterSpec(name, ParameterType.JSON) for name in parameters)
    session = CausalWorkerSession(tmp_path / "session")
    session.normalize_parameters(parameters, specs)
    parameters["selection_context"]["lookback"] = after
    with pytest.raises(RuntimeIntegrityError, match="冻结输入发生变化"):
        session.normalize_parameters(parameters, specs)


@pytest.mark.parametrize("after", [True, 1.0])
def test_integer_static_parameter_does_not_reuse_different_scalar_type(tmp_path, after):
    from research_pipeline.extensions.project_bundle import _thaw_payload
    parameters = _thaw_payload(_parameters())
    parameters["lookback"] = 1
    specs = tuple(ParameterSpec(name, ParameterType.JSON) for name in parameters if name != "lookback")
    specs += (ParameterSpec("lookback", ParameterType.INTEGER),)
    session = CausalWorkerSession(tmp_path / "session")
    session.normalize_parameters(parameters, specs)
    parameters["lookback"] = after
    with pytest.raises(RuntimeIntegrityError, match="冻结输入发生变化"):
        session.normalize_parameters(parameters, specs)
