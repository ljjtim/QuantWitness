from __future__ import annotations

import importlib
import inspect

from research_pipeline.runtime.execution_service import RuntimeExecutionService
from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
    production_runtime_adapter_code_hash,
)


def test_all_formal_definitions_bind_one_callable_adapter_with_current_digest() -> None:
    manifest = build_mainline_operator_manifest()
    adapter_ids = []
    for definition in manifest.definitions:
        reference = definition.runtime_adapter_ref
        adapter = getattr(importlib.import_module(reference.module_name), reference.symbol_name)
        assert callable(adapter)
        assert tuple(inspect.signature(adapter).parameters) == ("context",)
        assert production_runtime_adapter_code_hash(reference.adapter_id) == reference.code_hash
        adapter_ids.append(reference.adapter_id)
    assert len(adapter_ids) == len(set(adapter_ids)) == len(manifest.definitions)


def test_formal_execute_does_not_accept_caller_actions() -> None:
    parameters = inspect.signature(RuntimeExecutionService.execute).parameters
    assert "actions" not in parameters
    assert "environment" in parameters
    assert "_fixture_actions" not in parameters
    assert not hasattr(RuntimeExecutionService, "execute_fixture")


def test_cli_routes_execution_and_resume_to_application():
    from research_pipeline.cli.commands import COMMAND_MODULES

    assert COMMAND_MODULES["run"] == "research_pipeline.application.research_run"
    assert COMMAND_MODULES["resume"] == "research_pipeline.application.runtime_lifecycle"
