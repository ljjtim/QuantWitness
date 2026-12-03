"""便宜声明检查先于规则文件和来源读取，同次检查只执行一次。"""
from types import SimpleNamespace

import pytest
import yaml

from observation_package_support import copy_observation_package
from research_pipeline.application import research_plan
from research_pipeline.packages import compile_package_queries, load_research_package
from research_pipeline.packages import operator_graph, store
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from test_admission_compilation_reuse import PLATFORM


@pytest.mark.parametrize("fault", ["result", "parameter", "clock", "graph"])
def test_invalid_declaration_never_loads_scopes_or_reads_source(tmp_path, monkeypatch, fault):
    root = copy_observation_package(tmp_path / "package")
    path = root / "spec/research.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    if fault == "result":
        payload["result"] = {}
    elif fault == "parameter":
        payload["graph"]["nodes"][0]["parameters"]["unknown_parameter"] = True
    elif fault == "clock":
        payload["fixed_clock"] = "2000-01-01T00:00:00+08:00"
    else:
        payload["graph"]["unexpected"] = True
    path.write_text(yaml.safe_dump(payload, allow_unicode=True), encoding="utf-8")

    def forbidden(*args, **kwargs):
        pytest.fail("无效声明访问了规则或来源")

    monkeypatch.setattr(store, "_load_minute_scopes", forbidden)
    monkeypatch.setattr(research_plan, "_auto_admit_queries", forbidden)
    monkeypatch.setattr(research_plan, "load_compiled_catalog", forbidden)
    package = load_research_package(root)
    registry = build_mainline_operator_registry()
    with pytest.raises((ResearchPackageError, ValueError)):
        research_plan._execute_operator_graph(SimpleNamespace(), package,
                                             registry, {})


def test_prepared_graph_rebinds_platform_without_rechecking(tmp_path, monkeypatch):
    root = copy_observation_package(tmp_path / "package")
    package = load_research_package(root)
    registry = build_mainline_operator_registry()
    query_result = compile_package_queries(package)
    expected = operator_graph.compile_operator_graph_package(
        package, query_result=query_result, admission=registry, platform_admission=PLATFORM,
    )
    counts = {"admit": 0, "result": 0, "scope": 0}

    def counted(target, name, key):
        original = getattr(target, name)
        def call(*args, **kwargs):
            counts[key] += 1
            return original(*args, **kwargs)
        monkeypatch.setattr(target, name, call)

    from research_pipeline.packages import minute_scope_admission
    counted(type(registry), "admit", "admit")
    counted(operator_graph, "compile_result_spec", "result")
    counted(minute_scope_admission, "validate_minute_scope_graph", "scope")
    prepared = operator_graph.prepare_operator_graph_package(
        package, query_result=query_result, admission=registry,
    )
    assert counts == {"admit": 1, "result": 1, "scope": 0}
    operator_graph.validate_operator_graph_scopes(package, prepared)
    final = operator_graph.bind_operator_graph_platform(prepared, PLATFORM)
    assert final.payload() == expected.payload()
    assert final.plan_hash == expected.plan_hash
    assert final.result_spec is prepared.plan.result_spec
    assert counts == {"admit": 1, "result": 1, "scope": 1}


def test_source_preflight_follows_scope_validation(tmp_path, monkeypatch):
    root = copy_observation_package(tmp_path / "package")
    package = load_research_package(root)
    events = []
    original = research_plan.validate_operator_graph_scopes

    def scopes(*args):
        events.append("scope")
        return original(*args)

    class SourceReached(Exception):
        pass

    def source(*args, **kwargs):
        events.append("source")
        raise SourceReached

    monkeypatch.setattr(research_plan, "validate_operator_graph_scopes", scopes)
    monkeypatch.setattr(research_plan, "load_compiled_catalog", lambda *args: object())
    monkeypatch.setattr(research_plan, "_auto_admit_queries", source)
    with pytest.raises(SourceReached):
        research_plan._execute_operator_graph(SimpleNamespace(catalog_lock="unused"),
            package, build_mainline_operator_registry(), {})
    assert events == ["scope", "source"]



def test_missing_scope_rejected_before_source_preflight(tmp_path, monkeypatch):
    from test_minute_project_scope import _project_package

    root, *_ = _project_package(tmp_path)
    (root / "minute-scopes/market/rules.parquet").unlink()
    package = load_research_package(root)
    registry = build_mainline_operator_registry()

    def forbidden(*args, **kwargs):
        pytest.fail("缺失规则仍进入来源预检")

    monkeypatch.setattr(research_plan, "_auto_admit_queries", forbidden)
    monkeypatch.setattr(research_plan, "load_compiled_catalog", forbidden)
    with pytest.raises(ResearchPackageError, match="缺文件"):
        research_plan._execute_operator_graph(SimpleNamespace(), package, registry, {})
