"""计划加载在本次调用内复用估算，下一次加载仍独立校验。"""
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

import json

import pytest

from research_pipeline.application import research_plan_store
from research_pipeline.platform import typed_canonical_hash
import test_startup_simplification as startup_support


startup_manifest = startup_support.startup_manifest
explicit_startup_registry = startup_support.explicit_startup_registry
package_root = startup_support.package_root
publish_inputs = startup_support.publish_inputs


def test_each_load_parses_estimates_once(tmp_path, monkeypatch, publish_inputs):
    root = tmp_path / "plan"
    research_plan_store.publish_operator_graph_research_plan(root, **publish_inputs)
    original = research_plan_store.load_execution_estimates
    calls = []
    query_payloads = [value.query.to_dict() for value in publish_inputs["admitted_plans"].values()]
    query_hash_calls = []
    original_hash = research_plan_store.typed_canonical_hash

    def counted_hash(payload):
        if payload in query_payloads:
            query_hash_calls.append(payload)
        return original_hash(payload)

    monkeypatch.setattr(research_plan_store, "typed_canonical_hash", counted_hash)

    def counted(*args, **kwargs):
        result = original(*args, **kwargs)
        calls.append(result)
        return result

    monkeypatch.setattr(research_plan_store, "load_execution_estimates", counted)
    for _ in range(2):
        manifest, plans, *_ = research_plan_store.load_operator_graph_research_plan(target=root)
        assert set(manifest["execution_estimates"]) == set(plans)
    assert len(calls) == 2
    assert not query_hash_calls
    research_plan_store.load_operator_graph_research_plan(target=root, strict=True)
    assert len(query_hash_calls) == len(query_payloads)
    assert calls[0] is not calls[1]
    for request_id in calls[0]:
        assert calls[0][request_id] == calls[1][request_id]
        assert calls[0][request_id] is not calls[1][request_id]


@pytest.mark.parametrize("fault", ["schema", "query_identity"])
def test_next_load_rejects_changed_estimate(tmp_path, publish_inputs, fault):
    root = tmp_path / "plan"
    research_plan_store.publish_operator_graph_research_plan(root, **publish_inputs)
    research_plan_store.load_operator_graph_research_plan(target=root)
    path = root / research_plan_store.PLAN_MANIFEST
    manifest = json.loads(path.read_text(encoding="utf-8"))
    estimate = next(iter(manifest["execution_estimates"].values()))
    if fault == "schema":
        estimate["source_rows_upper"] = -1
    else:
        estimate["query_scope_hash"] = "0" * 64
    manifest.pop("manifest_hash")
    manifest["manifest_hash"] = typed_canonical_hash(manifest)
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="ExecutionEstimate"):
        research_plan_store.load_operator_graph_research_plan(target=root)


def test_reused_estimates_keep_query_pit_gate(publish_inputs):
    manifest = {
        "fixed_clock": "1900-01-01T00:00:00+00:00",
        "root_seed": 0,
        "execution_estimates": {
            key: value.to_dict()
            for key, value in publish_inputs["execution_estimates"].items()
        },
    }
    with pytest.raises(ValueError, match="as_of 晚于固定时钟"):
        research_plan_store._validate_admitted_query_facts(
            manifest, publish_inputs["admitted_plans"],
        )


@pytest.mark.parametrize("shared_scan", [None, "same", "different"])
def test_minute_physical_plan_is_published_and_loaded_without_database(
    tmp_path, package_root, monkeypatch, shared_scan,
):
    from argparse import Namespace
    import duckdb
    import yaml
    from research_pipeline.application import research_plan
    from research_pipeline.catalog import CompiledCatalog
    from research_pipeline.packages import load_research_package
    from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
    from test_admission_compilation_reuse import PLATFORM
    from test_data_plane_provider_contract import _execution_estimate
    from test_generic_run_admission import _admit_query
    from test_minute_data_plane import _admitted_index_plan
    from test_minute_scan_admission import _source

    def reject_database(*args, **kwargs):
        raise AssertionError("本次计划交接测试禁止数据库连接")
    monkeypatch.setattr(duckdb, "connect", reject_database)
    original = _admitted_index_plan(as_of="2024-01-08T00:00:00+08:00")
    spec_path = package_root / "spec/research.yaml"
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
    spec["as_of"] = original.query.as_of
    request = original.query.to_dict()
    request.pop("ir_version")
    request.pop("as_of")
    spec["requests"].append({"request_id": "prices", **request})
    spec["graph"]["nodes"].append({
        "node_id": "scan", "operator_id": "data.minute.scan", "operator_version": "1.0.0",
        "inputs": [], "strategies": [], "parameters": {
            "request_ids": ["prices"], "max_source_bytes": 80 * 1024**3,
            "max_batch_bytes": 123_456, "max_returned_rows": original.query.budget.max_rows,
            "scope_binding_hash": original.minute_capability_manifest_hash,
            "availability_policy_ref": original.minute_availability_rule,
        },
    })
    if shared_scan is not None:
        from copy import deepcopy
        second = deepcopy(spec["graph"]["nodes"][-1])
        second["node_id"] = "scan_b"
        if shared_scan == "different":
            second["parameters"].update(max_source_bytes=64 * 1024**3, max_batch_bytes=100_000)
        spec["graph"]["nodes"].append(second)
    spec_path.write_text(yaml.safe_dump(spec, allow_unicode=True), encoding="utf-8")
    minute_root = tmp_path / "minutes"
    _source(minute_root)
    registry = build_mainline_operator_registry()
    monkeypatch.setattr(research_plan, "load_compiled_catalog", lambda _: load_synthetic_compiled_catalog())

    def admit_sources(package, *, query_result, execution_budgets, **kwargs):
        admitted = {key: original if key == "prices" else _admit_query(query)
                    for key, query in zip(query_result.request_ids, query_result.queries, strict=True)}
        estimates = {key: _execution_estimate(plan, execution_budgets[key])
                     for key, plan in admitted.items()}
        platform = {**PLATFORM, "execution_estimates_hash": typed_canonical_hash(
            {key: value.to_dict() for key, value in sorted(estimates.items())})}
        return admitted, estimates, platform, True

    monkeypatch.setattr(research_plan, "_auto_admit_queries", admit_sources)
    _, prepared = research_plan._execute_operator_graph(
        Namespace(catalog_lock="declared", output=tmp_path / "plan", minute_data_root=minute_root),
        load_research_package(package_root), registry, {},
    )
    frozen = prepared.minute_scan_plans["prices"]
    assert frozen.budget.max_batch_bytes == (100_000 if shared_scan == "different" else 123_456)
    loaded = {}
    manifest, *_ = research_plan_store.load_operator_graph_research_plan(
        target=prepared.directory, loaded_minute_scan_plans=loaded,
    )
    assert loaded["prices"] == frozen
    assert manifest["minute_data_root"] == str(minute_root.resolve())
    assert manifest["minute_scan_plans"]["prices"] == frozen.to_dict()
