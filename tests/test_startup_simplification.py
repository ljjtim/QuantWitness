"""启动复用保持声明身份、诊断、数据预算与分钟规则门禁。"""
from argparse import Namespace
from copy import deepcopy
import json
from dataclasses import fields, replace
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from observation_package_support import copy_observation_package
from research_pipeline.application import research_package, research_plan, research_run
from research_pipeline.data_plane.execution_budget import bind_data_plane_request_budgets
from research_pipeline.packages import compile_research_package, load_research_package
from research_pipeline.packages import compiler, models, plan_contracts, store
from research_pipeline.packages.lint import diagnose_research_package, validate_lint_declarations
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.platform import typed_canonical_hash
from research_pipeline.platform.operator_contracts import OperatorGraphRecipe
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from test_admission_compilation_reuse import PLATFORM
from test_minute_project_scope import _project_package


@pytest.fixture(scope="module")
def startup_manifest():
    from research_pipeline.extensions import compile_operator_manifest
    from research_pipeline.runtime import operator_definitions

    return compile_operator_manifest((
        *operator_definitions.build_minute_operator_definitions(),
        *operator_definitions.build_data_event_daily_operator_definitions(),
        *operator_definitions.build_daily_model_operator_definitions(),
    ))


@pytest.fixture(autouse=True)
def explicit_startup_registry(startup_manifest, monkeypatch):
    """单元测试显式提供当前算子定义；正式晋级清单由集成门禁另验。"""
    from research_pipeline.runtime import compiler as runtime_compiler, operator_definitions, operator_registry

    monkeypatch.setattr(operator_definitions, "build_mainline_operator_manifest", lambda: startup_manifest)
    monkeypatch.setattr(operator_registry, "build_mainline_operator_manifest", lambda: startup_manifest)
    monkeypatch.setattr(runtime_compiler, "build_mainline_operator_manifest", lambda: startup_manifest)


@pytest.fixture
def package_root(tmp_path):
    return copy_observation_package(tmp_path / "package")


def test_lint_success_parses_package_queries_and_graph_once(package_root, monkeypatch):
    calls = {"package": 0, "queries": 0, "recipe": 0}
    for module, name, counter in (
        (store, "load_research_package", "package"),
        (compiler, "compile_package_queries", "queries"),
    ):
        original = getattr(module, name)
        def counted(*args, _original=original, _counter=counter, **kwargs):
            calls[_counter] += 1
            return _original(*args, **kwargs)
        monkeypatch.setattr(module, name, counted)
    original_recipe = OperatorGraphRecipe.from_dict.__func__
    def recipe(cls, payload):
        calls["recipe"] += 1
        return original_recipe(cls, payload)
    monkeypatch.setattr(OperatorGraphRecipe, "from_dict", classmethod(recipe))
    report = research_package._execute(Namespace(package_command="lint", package=package_root))
    assert report["execution_ready"] is False
    assert report["checks"]["schema"]["status"] == "pass"
    assert calls == {"package": 1, "queries": 1, "recipe": 1}


def test_lint_failure_keeps_all_original_diagnostics(package_root):
    path = package_root / "spec/research.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload.update(as_of=None, graph={})
    path.write_text(yaml.safe_dump(payload, allow_unicode=True), encoding="utf-8")
    expected = diagnose_research_package(package_root)
    with pytest.raises(ResearchPackageError) as caught:
        validate_lint_declarations(package_root)
    assert caught.value.failure_payload["issues"] == expected
    assert {issue["field"] for issue in expected} == {"as_of", "graph"}


def test_package_factory_hashes_frozen_payload_once_and_isolated(package_root, monkeypatch):
    package = load_research_package(package_root)
    mutable = yaml.safe_load((package_root / "spec/research.yaml").read_text(encoding="utf-8"))
    values = {item.name: getattr(package, item.name) for item in fields(package)
              if item.name not in {"package_id", "package_hash", "contract_version"}}
    values["spec_payload"] = mutable
    original = models.typed_canonical_hash
    calls = []
    def counted(payload):
        calls.append(payload)
        return original(payload)
    monkeypatch.setattr(models, "typed_canonical_hash", counted)
    rebuilt = models.ResearchPackage.build(**values)
    assert len(calls) == 1
    assert rebuilt == package
    assert rebuilt.package_hash == typed_canonical_hash(rebuilt.payload())
    mutable["requests"][0]["request_id"] = "changed"
    assert rebuilt.spec_payload["requests"][0]["request_id"] != "changed"
    with pytest.raises(ResearchPackageError, match="package_hash"):
        replace(rebuilt, package_hash="0" * 64)
    with pytest.raises(ResearchPackageError, match="package_id"):
        replace(rebuilt, package_id="wrong")
    values["spec_payload"] = {"unsupported": object()}
    with pytest.raises(ResearchPackageError, match="不支持类型"):
        models.ResearchPackage.build(**values)


def test_plan_factory_hashes_once_and_direct_constructor_checks(package_root, monkeypatch):
    package = load_research_package(package_root)
    original = plan_contracts.typed_canonical_hash
    calls = []
    def counted(payload):
        calls.append(payload)
        return original(payload)
    monkeypatch.setattr(plan_contracts, "typed_canonical_hash", counted)
    plan = compile_research_package(package, admission=build_mainline_operator_registry())
    assert len(calls) == 1
    assert plan.plan_hash == typed_canonical_hash(plan.identity_payload())
    assert replace(plan) == plan
    with pytest.raises(ResearchPackageError, match="hash"):
        replace(plan, plan_hash="0" * 64)
    values = {item.name: getattr(plan, item.name) for item in fields(plan)
              if item.name not in {"plan_hash", "contract_version"}}
    values["root_seed"] = -1
    with pytest.raises(ResearchPackageError, match="root_seed"):
        plan_contracts.OperatorGraphPlan.build(**values)


def test_admit_binds_only_data_budgets_then_compiles_once(package_root, tmp_path, monkeypatch):
    package = load_research_package(package_root)
    registry = build_mainline_operator_registry()
    calls, budgets = [], {}
    monkeypatch.setattr(research_plan, "load_compiled_catalog", lambda _: object())
    def preflight(self, recipe, **kwargs):
        calls.append("preflight")
    monkeypatch.setattr(type(registry), "preflight_parameters", preflight, raising=False)
    def auto_admit(loaded, **kwargs):
        assert loaded is package
        assert calls == ["preflight"]
        budgets.update(kwargs["execution_budgets"])
        assert kwargs["query_result"].request_ids == tuple(budgets)
        calls.append("data_admit")
        return {}, {}, PLATFORM, True
    monkeypatch.setattr(research_plan, "_auto_admit_queries", auto_admit)
    def publish(target, **kwargs):
        assert calls == ["preflight", "data_admit"]
        assert kwargs["minute_scan_plans"] == {}
        assert kwargs["minute_data_root"] is None
        plan, dag = kwargs["plan"], kwargs["dag"]
        final = bind_data_plane_request_budgets(
            request_queries=dict(zip(plan.request_ids, plan.queries, strict=True)),
            recipe_nodes=plan.recipe.nodes, dag=dag,
        )
        assert final == budgets
        injected = next(node for node in plan.recipe.nodes if node.operator_id == "data.catalog.admission")
        assert all(injected.parameters[key] == value for key, value in PLATFORM.items())
        calls.append("publish")
        return SimpleNamespace(directory=Path(target), manifest={})
    monkeypatch.setattr(research_plan, "publish_operator_graph_research_plan", publish)
    result, prepared = research_plan._execute_operator_graph(
        Namespace(catalog_lock="fixture", output=tmp_path / "plan"), package, registry, {},
    )
    assert result["execution_ready"] is True
    assert calls == ["preflight", "data_admit", "publish"]


def test_minute_compilation_scope_loads_same_source_once(tmp_path, monkeypatch):
    from research_pipeline.domain import minute_scope_input
    target, _, _, sessions, rules = _project_package(tmp_path)
    calls = []
    original = minute_scope_input.load_minute_scope_input
    def counted(root, reference, **kwargs):
        calls.append(dict(reference))
        return original(root, reference, **kwargs)
    monkeypatch.setattr(minute_scope_input, "load_minute_scope_input", counted)
    package = load_research_package(target)
    compiled = compile_research_package(package, admission=build_mainline_operator_registry())
    manifest = json.loads((target / "minute-scopes/market/manifest.json").read_bytes())
    assert calls == [dict(
        contract_version="minute-scope-input-v1", name="market",
        calendar_hash=sessions.bundle_hash, rules_hash=rules.bundle_hash,
        calendar_files_hash=minute_scope_input._columnar_calendar_hash(manifest),
    )]
    assert {node.node_id for node in compiled.recipe.nodes if "minute_scope" in node.parameters} == {"bars_1m"}


def test_minute_scope_content_hash_still_rejects(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    target, _, _, _, _ = _project_package(tmp_path)
    file = target / "minute-scopes/market/rules.parquet"
    table = pq.read_table(file)
    available = table["available_at"].to_pylist()
    available[0] = "2024-01-02T00:00:00+08:00"
    table = table.set_column(table.schema.get_field_index("available_at"), "available_at",
                             pa.array(available, type=pa.string()))
    pq.write_table(table, file)
    with pytest.raises(ResearchPackageError, match="摘要|hash"):
        compile_research_package(load_research_package(target), admission=build_mainline_operator_registry())


@pytest.mark.parametrize("mismatch", [False, True])
def test_run_validates_paths_once_and_keeps_clock_gate(tmp_path, monkeypatch, mismatch):
    calls = []
    args = Namespace(run_root=tmp_path / "run", root_seed=1, clock="2024-01-01T00:00:00+08:00")
    monkeypatch.setattr(research_run, "_require_formal_execution_arguments", lambda _: None)
    monkeypatch.setattr(research_run, "_require_data_run_arguments", lambda _: None)
    monkeypatch.setattr(research_run, "_validate_run_paths", lambda _: calls.append("paths"))
    owner = SimpleNamespace(start=lambda: owner, stop=lambda: None)
    monkeypatch.setattr(research_run, "RuntimeLiveness", lambda *a, **k: owner)
    args.plan = tmp_path / "plan"
    monkeypatch.setattr(research_run, "read_prepared_research_plan", lambda **k: SimpleNamespace(
        manifest={"root_seed": 2 if mismatch else 1, "fixed_clock": args.clock},
        admitted={}, dag=None, recipe=SimpleNamespace(nodes=()), registry=None,
        minute_scope_inputs={}, minute_scan_plans={},
    ))
    monkeypatch.setattr(research_run, "_validate_frozen_input_source", lambda *a: calls.append("source"))
    monkeypatch.setattr(research_run, "admitted_implementation_manifest_hash", lambda _: "fixture")
    class ReachedResources(Exception):
        pass
    def resources(_):
        raise ReachedResources
    monkeypatch.setattr(research_run, "_runtime_resource_capacity", resources)
    with pytest.raises(ValueError if mismatch else ReachedResources):
        research_run._execute_operator_graph(args)
    assert calls == (["paths"] if mismatch else ["paths", "source"])


def test_published_plan_roundtrip_and_run_gate(tmp_path, monkeypatch):
    from test_generic_run_admission import test_generic_run_with_explicit_observation_package

    test_generic_run_with_explicit_observation_package(tmp_path, monkeypatch)


@pytest.mark.parametrize("tampered", [False, True])
def test_plan_registry_loader_keeps_implementation_identity_gate(tmp_path, monkeypatch, tampered):
    from research_pipeline.application import research_plan_store

    bundle_hash = "1" * 64
    (tmp_path / research_plan_store.PROJECT_BUNDLE_DIRECTORY / bundle_hash).mkdir(parents=True)
    identity = {"implementation_id": "project.fixture", "code_hash": "2" * 64}
    registry = SimpleNamespace(bundle_hashes=(bundle_hash,), implementation_identities={"project.fixture": identity})
    monkeypatch.setattr(research_plan_store, "build_admitted_operator_registry", lambda *a, **k: registry)
    expected = {"project.fixture": "0" * 64 if tampered else typed_canonical_hash(identity)}
    load = lambda: research_plan_store._load_plan_operator_registry(
        root=tmp_path, project_admission={"project_id": "fixture", "bundle_hashes": [bundle_hash],
                                          "implementation_hashes": expected},
    )
    if tampered:
        with pytest.raises(ValueError, match="准入身份不一致"):
            load()
    else:
        assert load() is registry


def test_lint_missing_graph_preserves_strict_schema_error(package_root):
    path = package_root / "spec/research.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload.pop("graph")
    path.write_text(yaml.safe_dump(payload, allow_unicode=True), encoding="utf-8")
    with pytest.raises(ResearchPackageError, match="spec schema.*graph"):
        research_package._execute(Namespace(package_command="lint", package=package_root))


def test_json_package_preserves_identity_without_yaml_parser(package_root, monkeypatch):
    expected = load_research_package(package_root)
    for name in store.PACKAGE_FILES:
        path = package_root / name
        payload = yaml.safe_load(path.read_text(encoding="utf-8"))
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    def forbidden(*args, **kwargs):
        raise AssertionError("普通 JSON 声明不应进入 YAML 解析器")
    monkeypatch.setattr(store.yaml, "load", forbidden)
    assert load_research_package(package_root) == expected


@pytest.mark.parametrize("text,pattern", [
    ("[1, 2]", "顶层必须是映射"),
    ("!!python/object/apply:os.system ['invalid']", "无法读取"),
])
def test_package_loader_rejects_non_mapping_and_unsafe_yaml(tmp_path, text, pattern):
    (tmp_path / "package.yaml").write_text(text, encoding="utf-8")
    with pytest.raises(ResearchPackageError, match=pattern):
        store._load_yaml(tmp_path, "package.yaml")


def test_flow_yaml_still_uses_safe_c_loader_when_available(tmp_path, monkeypatch):
    (tmp_path / "package.yaml").write_text("{key: value}", encoding="utf-8")
    original = store.yaml.load
    loaders = []
    def observed(*args, **kwargs):
        loaders.append(kwargs["Loader"])
        return original(*args, **kwargs)
    monkeypatch.setattr(store.yaml, "load", observed)
    assert store._load_yaml(tmp_path, "package.yaml") == {"key": "value"}
    assert loaders == [getattr(yaml, "CSafeLoader", yaml.SafeLoader)]


@pytest.mark.parametrize("fault", ["content", "coverage", "policy"])
def test_calendar_reuse_keeps_content_and_each_node_scope(tmp_path, fault):
    from research_pipeline.packages.minute_scope_admission import validate_minute_scope_graph
    from test_minute_project_scope import project_inputs, CODE, START, END

    from research_pipeline.domain.minute_scope_input import write_minute_scope_input
    from research_pipeline.packages.minute_scope_admission import load_graph_minute_scopes

    sessions, rules = project_inputs()
    first = write_minute_scope_input(tmp_path, name="market", calendar=sessions, rules=rules)
    scopes = load_graph_minute_scopes(tmp_path, ({"minute_scope": first},))
    def node(name, operator, parameters, inputs=()):
        return SimpleNamespace(node_id=name, operator_id=operator, parameters=parameters,
            inputs=tuple(SimpleNamespace(input_port=port, source_node_id=source) for port, source in inputs))
    second = deepcopy(first)
    if fault == "content":
        second["calendar_hash"] = "0" * 64
    scans = [node("scan1", "data.minute.scan", {"request_ids": ["prices1"]}),
             node("scan2", "data.minute.scan", {"request_ids": ["prices2"]})]
    bars = [node("bars1", "research.bars.minute_resample", {
                "session_policy_ref": sessions.policies[0].policy_id, "minute_scope": first}, (("minute_1m", "scan1"),)),
            node("bars2", "research.bars.minute_resample", {
                "session_policy_ref": "wrong" if fault == "policy" else sessions.policies[0].policy_id,
                "minute_scope": second}, (("minute_1m", "scan2"),))]
    query = SimpleNamespace(dataset_id="cn_equity.minute_bar", adjustment="raw",
                            universe=SimpleNamespace(instruments=(CODE,)),
                            time_range=SimpleNamespace(start_at=START, end_at=END), visible_end_at=END)
    other = SimpleNamespace(dataset_id="cn_equity.minute_bar", adjustment="raw",
                            universe=SimpleNamespace(instruments=("000004.XSHE",)),
                            time_range=query.time_range, visible_end_at=END)
    recipe = SimpleNamespace(nodes=(*scans, *bars))
    queries = {"prices1": query, "prices2": other if fault == "coverage" else query}
    if fault == "policy":
        # 完整项目日历按证券和日期选版，不使用参考范围的单一政策参数。
        validate_minute_scope_graph(recipe, queries, scope_inputs=scopes)
    else:
        with pytest.raises(ValueError):
            validate_minute_scope_graph(recipe, queries, scope_inputs=scopes)


@pytest.fixture
def publish_inputs(package_root):
    from test_generic_run_admission import _admit_query
    from test_data_plane_provider_contract import _data_plane_execution_budget, _execution_estimate
    from research_pipeline.runtime.operator_registry import compile_operator_graph_dag

    package = load_research_package(package_root)
    registry = build_mainline_operator_registry()
    plan = compile_research_package(package, admission=registry)
    admitted = {key: _admit_query(query) for key, query in zip(plan.request_ids, plan.queries, strict=True)}
    budget = _data_plane_execution_budget(plan, registry)
    estimates = {key: _execution_estimate(value, budget) for key, value in admitted.items()}
    admission = {**PLATFORM, "execution_estimates_hash": typed_canonical_hash(
        {key: value.to_dict() for key, value in sorted(estimates.items())})}
    plan = compile_research_package(package, admission=registry, platform_admission=admission)
    return dict(package_id=package.package_id, plan=plan,
        research_identity=package.research_identity_payload(plan_hash=plan.plan_hash),
        metric_contract={"contract_hash": package.metric_contract.contract_hash, **package.metric_contract.payload()},
        claim_contract={"contract_hash": package.claim_contract.contract_hash, **package.claim_contract.payload()},
        admitted_plans=admitted, execution_estimates=estimates,
        dag=compile_operator_graph_dag(plan, registry), registry=registry)


def test_normal_load_rejects_changed_used_implementation(tmp_path, monkeypatch, publish_inputs):
    from research_pipeline.application import research_plan_store
    directory = tmp_path / "plan"
    research_plan_store.publish_operator_graph_research_plan(directory, **publish_inputs)
    registry = publish_inputs["registry"]
    node = publish_inputs["plan"].recipe.nodes[0]
    original = registry.binding

    def changed(name, version):
        binding = original(name, version)
        if (name, version) == (node.operator_id, node.operator_version):
            return replace(binding, implementation_id=binding.implementation_id + ".changed")
        return binding

    monkeypatch.setattr(registry, "binding", changed)
    monkeypatch.setattr(research_plan_store, "_load_plan_operator_registry", lambda **_: registry)
    with pytest.raises(ValueError, match="算子或策略实现改变"):
        research_plan_store.load_operator_graph_research_plan(target=directory, strict=False)


def test_publish_skips_same_session_loader_but_later_disk_load_revalidates(tmp_path, monkeypatch, publish_inputs):
    from research_pipeline.application import research_plan_store
    destination = tmp_path / "published"
    def forbidden(**kwargs):
        raise AssertionError("发布不得重新加载同次已验证计划")
    with monkeypatch.context() as patch:
        patch.setattr(research_plan_store, "load_operator_graph_research_plan", forbidden)
        research_plan_store.publish_operator_graph_research_plan(destination, **publish_inputs)
    compile_dag = research_plan_store.compile_operator_graph_dag
    calls = []
    def counted(*args, **kwargs):
        calls.append(True)
        return compile_dag(*args, **kwargs)
    monkeypatch.setattr(research_plan_store, "compile_operator_graph_dag", counted)
    manifest, *_ = research_plan_store.load_operator_graph_research_plan(target=destination, strict=False)
    assert not calls
    research_plan_store.load_operator_graph_research_plan(target=destination, strict=True)
    assert len(calls) == 1
    assert manifest["package_plan_hash"] == publish_inputs["plan"].plan_hash
    path = destination / research_plan_store.OPERATOR_GRAPH_PLAN
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["root_seed"] += 1
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="冻结计划文件内容不一致"):
        research_plan_store.load_operator_graph_research_plan(target=destination)


@pytest.mark.parametrize("fault,pattern", [
    ("identity", "research identity"), ("contract", "内容 hash"),
    ("contract_binding", "合同 hash"), ("package_id", "package_id"),
    ("query", "QueryIR 内容"), ("future", "as_of 晚于固定时钟"),
])
def test_publish_keeps_unique_prewrite_checks(tmp_path, publish_inputs, fault, pattern):
    from research_pipeline.application import research_plan_store
    if fault == "identity":
        publish_inputs["research_identity"]["plan_hash"] = "0" * 64
    elif fault == "contract":
        publish_inputs["metric_contract"]["contract_hash"] = "0" * 64
    elif fault == "contract_binding":
        publish_inputs["research_identity"]["metric_contract_hash"] = "0" * 64
    elif fault == "package_id":
        publish_inputs["package_id"] = "wrong"
    else:
        key = next(iter(publish_inputs["admitted_plans"]))
        admitted = publish_inputs["admitted_plans"][key]
        query = replace(admitted.query, as_of="2099-01-01")
        publish_inputs["admitted_plans"][key] = replace(admitted, query=query)
        if fault == "future":
            plan = publish_inputs["plan"]
            values = {field.name: getattr(plan, field.name) for field in fields(plan)
                      if field.name not in {"plan_hash", "contract_version"}}
            values["queries"] = tuple(query if request == key else original
                for request, original in zip(plan.request_ids, plan.queries, strict=True))
            publish_inputs["plan"] = plan_contracts.OperatorGraphPlan.build(**values)
            publish_inputs["research_identity"]["plan_hash"] = publish_inputs["plan"].plan_hash
    with pytest.raises(ValueError, match=pattern):
        research_plan_store.publish_operator_graph_research_plan(tmp_path / "rejected", **publish_inputs)
    assert not (tmp_path / "rejected").exists()
    assert not (tmp_path / ".rejected.tmp").exists()


def test_publish_failure_preserves_atomic_directory(tmp_path, monkeypatch, publish_inputs):
    from research_pipeline.application import research_plan_store
    def interrupted(*args):
        raise OSError("发布中断")
    monkeypatch.setattr(research_plan_store.os, "replace", interrupted)
    with pytest.raises(OSError, match="发布中断"):
        research_plan_store.publish_operator_graph_research_plan(tmp_path / "atomic", **publish_inputs)
    assert not (tmp_path / "atomic").exists()
    assert not (tmp_path / ".atomic.tmp").exists()


def test_graph_identity_reuses_immutable_nodes_and_detects_parameter_change(monkeypatch):
    from research_pipeline.platform import operator_contracts as contracts
    source = {"nested": {"prices": [1, 2, 3]}}
    node = contracts.OperatorNodeRecipe("node", "operator.fixture", "1.0.0", (), source, ())
    calls = []
    original = contracts.typed_canonical_hash
    def counted(payload):
        if "parameters" in payload:
            calls.append(payload)
        return original(payload)
    monkeypatch.setattr(contracts, "typed_canonical_hash", counted)
    first = contracts.OperatorGraphRecipe.build(graph_id="first", nodes=(node,))
    second = contracts.OperatorGraphRecipe.build(graph_id="second", nodes=(node,))
    assert len(calls) == 1
    assert first.recipe_hash != second.recipe_hash
    source["nested"]["prices"][0] = 999
    assert node.parameters["nested"]["prices"] == (1, 2, 3)
    changed = replace(node, parameters=source)
    assert changed.content_hash != node.content_hash
    assert contracts.OperatorGraphRecipe.build(graph_id="first", nodes=(changed,)).recipe_hash != first.recipe_hash
    assert contracts.OperatorGraphRecipe.from_dict(first.payload()).recipe_hash == first.recipe_hash
    with pytest.raises(contracts.OperatorContractError, match="hash"):
        replace(first, recipe_hash="0" * 64)


def test_plan_identity_does_not_expand_recipe(package_root, monkeypatch):
    plan = compile_research_package(load_research_package(package_root), admission=build_mainline_operator_registry())
    def forbidden(*args, **kwargs):
        raise AssertionError("计划身份不得重新展开不可变图参数")
    monkeypatch.setattr(OperatorGraphRecipe, "to_dict", forbidden)
    assert replace(plan).plan_hash == plan.plan_hash


def test_minute_scope_consumes_frozen_payload_without_thawing(tmp_path, monkeypatch):
    from research_pipeline.packages.minute_scope_admission import validate_minute_scope_graph
    target, _, _, _, _ = _project_package(tmp_path)
    package = load_research_package(target)
    queries = compiler.compile_package_queries(package)
    recipe = OperatorGraphRecipe.from_dict(package.spec_payload["graph"])
    def forbidden(*args, **kwargs):
        raise AssertionError("分钟范围准入不得解冻整份规则")
    monkeypatch.setattr(models, "_thaw_mapping", forbidden)
    validate_minute_scope_graph(recipe, dict(zip(queries.request_ids, queries.queries, strict=True)),
        scope_inputs=package.minute_scope_inputs)


def test_cached_node_identity_freezes_direct_constructor_sequences():
    from research_pipeline.platform import operator_contracts as contracts
    inputs = [contracts.InputBinding("input", "source", "output")]
    strategies = []
    node = contracts.OperatorNodeRecipe("node", "operator.fixture", "1.0.0", inputs, {}, strategies)
    identity = node.content_hash
    inputs.clear()
    strategies.append(None)
    assert len(node.inputs) == 1
    assert node.strategies == ()
    assert node.content_hash == identity
    nodes = [node]
    recipe = contracts.OperatorGraphRecipe.build(graph_id="frozen", nodes=(node,))
    direct = contracts.OperatorGraphRecipe("frozen", nodes, recipe.recipe_hash)
    nodes.clear()
    assert direct.nodes == (node,)
    assert contracts.OperatorGraphRecipe.from_dict(direct.payload()).recipe_hash == recipe.recipe_hash


@pytest.mark.parametrize("mutation", ["node_parameter", "unknown_plan_field"])
def test_loaded_plan_rejects_changed_payload(tmp_path, publish_inputs, mutation):
    from research_pipeline.application import research_plan_store
    root = tmp_path / "changed"
    research_plan_store.publish_operator_graph_research_plan(root, **publish_inputs)
    path = root / research_plan_store.OPERATOR_GRAPH_PLAN
    payload = json.loads(path.read_text(encoding="utf-8"))
    if mutation == "node_parameter":
        payload["recipe"]["nodes"][0]["parameters"]["changed"] = {"nested": [1, 2]}
    else:
        payload["unexpected"] = True
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError):
        research_plan_store.load_operator_graph_research_plan(target=root)


def test_old_full_payload_identity_requires_new_admission(package_root):
    plan = compile_research_package(load_research_package(package_root), admission=build_mainline_operator_registry())
    assert typed_canonical_hash(plan.payload()) != plan.plan_hash
    with pytest.raises(ValueError, match="hash"):
        replace(plan, plan_hash=typed_canonical_hash(plan.payload()))
