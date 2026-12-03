"""分钟列式来源随研究包和冻结计划流转，不访问数据库。"""
import json

import pytest
import yaml

from research_pipeline.application.research_plan_store import (
    OPERATOR_GRAPH_PLAN, load_operator_graph_research_plan, publish_operator_graph_research_plan,
)
from research_pipeline.domain.minute_rule_snapshots import MinuteRuleSnapshotError
from research_pipeline.packages import load_research_package
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.store import read_package_documents
from research_pipeline.packages.variants import expand_research_package_variants
from research_pipeline.workspace import initialize_workspace
from tests.test_minute_project_scope import _project_package


@pytest.fixture
def publish_inputs(package_root, tmp_path):
    from datetime import timedelta

    import pyarrow as pa
    import pyarrow.parquet as pq

    from research_pipeline.application.research_plan import _admit_minute_scan_plans
    from research_pipeline.data_plane.execution_budget import bind_data_plane_request_budgets
    from research_pipeline.packages import compile_research_package
    from research_pipeline.platform import typed_canonical_hash
    from research_pipeline.runtime.operator_registry import build_mainline_operator_registry, compile_operator_graph_dag
    from tests.test_admission_compilation_reuse import PLATFORM
    from tests.test_data_plane_provider_contract import _execution_estimate
    from tests.test_minute_project_scope import CODE, START
    from tests.test_minute_resampling import _source_schema
    from tests.test_minute_runtime_adapters import _admit_all

    package = load_research_package(package_root)
    registry = build_mainline_operator_registry()
    plan = compile_research_package(package, admission=registry)
    admitted = _admit_all(plan)
    minute_root = tmp_path / "minute-data"
    source = minute_root / "stock/year=2024/month=01/data.parquet"
    source.parent.mkdir(parents=True)
    rows = [{
        "code": CODE, "dt": (START + timedelta(days=day, minutes=1)).replace(tzinfo=None),
        "open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0,
        "volume": 100.0, "money": 1000.0, "avg": 10.0,
    } for day in range(2)]
    pq.write_table(pa.Table.from_pylist(rows, schema=_source_schema()), source)
    scan_plans = _admit_minute_scan_plans(plan.recipe, admitted, minute_data_root=minute_root)
    budgets = bind_data_plane_request_budgets(
        request_queries={key: item.query for key, item in admitted.items()},
        recipe_nodes=plan.recipe.nodes, dag=compile_operator_graph_dag(plan, registry),
    )
    estimates = {key: _execution_estimate(value, budgets[key]) for key, value in admitted.items()}
    admission = {**PLATFORM, "execution_estimates_hash": typed_canonical_hash(
        {key: value.to_dict() for key, value in sorted(estimates.items())})}
    plan = compile_research_package(package, admission=registry, platform_admission=admission)
    return dict(package_id=package.package_id, plan=plan,
        research_identity=package.research_identity_payload(plan_hash=plan.plan_hash),
        metric_contract={"contract_hash": package.metric_contract.contract_hash, **package.metric_contract.payload()},
        claim_contract={"contract_hash": package.claim_contract.contract_hash, **package.claim_contract.payload()},
        admitted_plans=admitted, execution_estimates=estimates,
        minute_scan_plans=scan_plans, minute_data_root=minute_root,
        dag=compile_operator_graph_dag(plan, registry), registry=registry)


@pytest.fixture
def package_root(tmp_path):
    root, *_ = _project_package(tmp_path)
    return root


def assert_source_copied(package, original):
    source = package.minute_scope_inputs["market"]
    previous = original.minute_scope_inputs["market"]
    assert source.reference == previous.reference
    assert source.calendar == previous.calendar
    assert source.rules == previous.rules
    assert source.root != previous.root
    original_files = {file.name: file.read_bytes() for file in
                      (previous.root / "minute-scopes/market").iterdir()}
    copied_files = {file.name: file.read_bytes() for file in
                    (source.root / "minute-scopes/market").iterdir()}
    assert copied_files == original_files


def test_workspace_init_copies_full_minute_source(tmp_path, package_root):
    original = load_research_package(package_root)
    config = initialize_workspace(tmp_path / "workspace", from_package=package_root,
                                  parameters={"features.lookback_bars": 3})
    copied = load_research_package(config.package_root)
    assert_source_copied(copied, original)
    original_scope = package_root / "minute-scopes/market"
    (original_scope / "rules.parquet").unlink()
    independent = load_research_package(config.package_root)
    assert independent.minute_scope_inputs["market"].rules == original.minute_scope_inputs["market"].rules


def test_package_variant_copies_full_minute_source(tmp_path, package_root):
    original = load_research_package(package_root)
    manifest = tmp_path / "variants.yaml"
    manifest.write_text(yaml.safe_dump({
        "contract_version": "research-package-variant-set-v1",
        "base_package_hash": original.package_hash,
        "variants": [{"variant_id": "lookback", "package_slug": "minute_lookback",
                      "display_name": "分钟回看变体", "package_version": "1.0.0",
                      "graph_id": "minute.lookback.variant", "parameter_overrides": [
                          {"node_id": "features", "parameter_name": "lookback_bars", "value": 3},
                      ]}],
    }, allow_unicode=True), encoding="utf-8")
    output = expand_research_package_variants(base_root=package_root, manifest_path=manifest,
                                              output_root=tmp_path / "variants")
    copied = load_research_package(output["variants"][0]["path"])
    assert copied.package_hash != original.package_hash
    assert_source_copied(copied, original)


def test_plan_publish_load_freezes_scope_and_reuses_one_loaded_object(tmp_path, package_root, publish_inputs, monkeypatch):
    from research_pipeline.domain import minute_scope_input

    original = load_research_package(package_root)
    prepared = publish_operator_graph_research_plan(tmp_path / "plan", **publish_inputs,
                                                     minute_scope_inputs=original.minute_scope_inputs)
    plan_root = prepared.directory
    assert prepared.minute_scope_inputs["market"].calendar is original.minute_scope_inputs["market"].calendar
    assert "rules" not in vars(prepared.minute_scope_inputs["market"])
    (package_root / "minute-scopes/market/rules.parquet").unlink()
    loads = []
    load_calendar = minute_scope_input._load_scope_calendar
    load_rules = minute_scope_input._load_scope_rules

    def counted_calendar(*args, **kwargs):
        loads.append("calendar")
        return load_calendar(*args, **kwargs)

    def counted_rules(*args):
        loads.append("rules")
        return load_rules(*args)

    monkeypatch.setattr(minute_scope_input, "_load_scope_calendar", counted_calendar)
    monkeypatch.setattr(minute_scope_input, "_load_scope_rules", counted_rules)
    scopes = {}
    scans = {}
    manifest, _, _, recipe, _ = load_operator_graph_research_plan(
        target=plan_root, loaded_minute_scopes=scopes, loaded_minute_scan_plans=scans,
    )
    assert manifest["package_plan_hash"] == publish_inputs["plan"].plan_hash
    assert scans == publish_inputs["minute_scan_plans"]
    assert manifest["minute_data_root"] == str(publish_inputs["minute_data_root"].resolve())
    assert loads == []
    assert scopes["market"].root == plan_root
    assert scopes["market"].calendar == original.minute_scope_inputs["market"].calendar
    assert loads == ["calendar"]
    assert scopes["market"].rules == original.minute_scope_inputs["market"].rules
    assert scopes["market"].rules is scopes["market"].rules
    assert loads == ["calendar", "rules"]
    load_operator_graph_research_plan(target=plan_root, strict=True)
    assert loads == ["calendar", "rules", "calendar", "rules"]
    assert all(node.parameters["minute_scope"] == scopes["market"].reference
               for node in recipe.nodes if "minute_scope" in node.parameters)


@pytest.mark.parametrize("fault", ["missing_file", "wrong_origin", "wrong_bytes"])
def test_frozen_plan_rejects_missing_or_mismatched_source(tmp_path, package_root, publish_inputs, fault):
    source = load_research_package(package_root)
    root = publish_operator_graph_research_plan(tmp_path / "plan", **publish_inputs,
                                               minute_scope_inputs=source.minute_scope_inputs).directory
    path = root / "minute-scopes/market/rules.parquet"
    if fault == "missing_file":
        from stat import S_IWRITE

        path.chmod(path.stat().st_mode | S_IWRITE)
        path.unlink()
    elif fault == "wrong_bytes":
        from stat import S_IWRITE

        path.chmod(path.stat().st_mode | S_IWRITE)
        with path.open("ab") as stream:
            stream.write(b"change")
    else:
        path = root / "minute-scopes/market/manifest.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["reference"]["calendar_hash"] = "0" * 64
        path.write_text(json.dumps(payload), encoding="utf-8")
    scopes, scans = {}, {}
    with pytest.raises((ResearchPackageError, MinuteRuleSnapshotError), match="缺文件|摘要不一致"):
        load_operator_graph_research_plan(
            target=root, loaded_minute_scopes=scopes, loaded_minute_scan_plans=scans,
        )
    assert not scopes and not scans


def test_plan_publish_rejects_source_changed_after_admission(tmp_path, package_root, publish_inputs):
    source = load_research_package(package_root)
    scopes = dict(source.minute_scope_inputs)
    with (package_root / "minute-scopes/market/rules.parquet").open("ab") as stream:
        stream.write(b"change")
    root = tmp_path / "plan"
    with pytest.raises(MinuteRuleSnapshotError, match="已准入分钟输入文件发生变化"):
        publish_operator_graph_research_plan(root, **publish_inputs, minute_scope_inputs=scopes)
    assert not root.exists()


def test_doctor_verifies_minute_scope_from_invocation(tmp_path, package_root, publish_inputs, monkeypatch):
    from research_pipeline.application import research_plan_store
    from research_pipeline.operations import run_research_doctor
    from research_pipeline.platform import typed_canonical_hash
    from research_pipeline.platform.audit_mode import strict_audit_enabled, strict_audit_scope, strict_cache_identity
    from tests.test_generic_lifecycle import _run_to_result

    source = load_research_package(package_root)
    plan = publish_operator_graph_research_plan(
        tmp_path / "plan", **publish_inputs, minute_scope_inputs=source.minute_scope_inputs)
    _, run_root, *_ = _run_to_result(tmp_path, "doctor.minute_scope")
    invocation = {
        "contract_version": "research-operator-dag-invocation-v17",
        "plan": str(plan.directory), "run_root": str(run_root.resolve()),
        "data_db": None, "source_dbs": {}, "minute_data_root": plan.manifest["minute_data_root"],
        "artifact_root": str(run_root / "artifacts"), "holdout_ledger_anchor": str(run_root / "holdout"),
        "result_store": str(run_root / "results"), "mode": "deterministic_serial", "workers": 1,
        "root_seed": plan.manifest["root_seed"], "clock": plan.manifest["fixed_clock"],
        "execution_engine": "unified", "reuse_run_roots": [],
        "resource_capacity": {"memory_bytes": 1000, "cpu_slots": 1, "temp_bytes": 1000, "max_workers": 1},
        "resource_governance": None, "local_process_slots": 6,
    }
    (run_root / "operator-dag-invocation.json").write_text(
        json.dumps({**invocation, "invocation_hash": typed_canonical_hash(invocation)}), encoding="utf-8")
    (run_root / "research.identity.json").write_text(json.dumps(plan.manifest["research_identity"]), encoding="utf-8")
    compile_dag = research_plan_store.compile_operator_graph_dag

    def compile_with_frozen_identity(*args, **kwargs):
        assert strict_audit_enabled()
        assert not strict_cache_identity()
        return compile_dag(*args, **kwargs)

    monkeypatch.setattr(research_plan_store, "compile_operator_graph_dag", compile_with_frozen_identity)
    from argparse import Namespace
    from stat import S_IWRITE
    from research_pipeline.cli.commands.operations_lifecycle import DoctorFailedError, _execute

    args = Namespace(command="doctor", run_root=[run_root], lean_home=[])
    with strict_audit_scope(True):
        assert _execute(args)["doctor_status"] == "pass"
        assert strict_cache_identity()
    assert run_research_doctor(run_roots=(run_root,)).status == "fail"

    rules = plan.directory / "minute-scopes/market/parameters.parquet"
    original_mode = rules.stat().st_mode
    rules.chmod(original_mode | S_IWRITE)
    try:
        with rules.open("ab") as stream:
            stream.write(b"change")
    finally:
        rules.chmod(original_mode)
    with pytest.raises(DoctorFailedError) as failure:
        _execute(args)
    assert "Parquet 文件摘要不一致" in failure.value.failure_payload["findings"][0]["message"]


def test_invalid_frozen_recipe_is_rejected_before_reading_rules(
    tmp_path, package_root, publish_inputs, monkeypatch,
):
    from research_pipeline.domain import minute_scope_input

    source = load_research_package(package_root)
    root = publish_operator_graph_research_plan(
        tmp_path / "plan", **publish_inputs, minute_scope_inputs=source.minute_scope_inputs,
    ).directory
    path = root / OPERATOR_GRAPH_PLAN
    graph = json.loads(path.read_text(encoding="utf-8"))
    graph["recipe"]["recipe_hash"] = "0" * 64
    path.write_text(json.dumps(graph), encoding="utf-8")

    def unexpected(*args, **kwargs):
        raise AssertionError("配方校验失败时无需读取历史规则")

    monkeypatch.setattr(minute_scope_input, "load_frozen_minute_scope", unexpected)
    with pytest.raises(ValueError, match="冻结计划文件内容不一致: operator-graph-plan"):
        load_operator_graph_research_plan(target=root)


def test_documents_reuse_source_within_session_and_new_read_observes_change(package_root, monkeypatch):
    from research_pipeline.domain import minute_scope_input

    loads = []
    loader = minute_scope_input.load_minute_scope_input

    def counted(root, reference, **options):
        loads.append(dict(reference))
        return loader(root, reference, **options)

    monkeypatch.setattr(minute_scope_input, "load_minute_scope_input", counted)
    documents = read_package_documents(package_root)
    first = load_research_package(package_root, documents=documents)
    second = load_research_package(package_root, documents=documents)
    assert len(loads) == 0
    assert first.minute_scope_inputs["market"] is second.minute_scope_inputs["market"]
    assert len(loads) == 1
    (package_root / "minute-scopes/market/sources.parquet").unlink()
    assert load_research_package(package_root, documents=documents).minute_scope_inputs["market"] is first.minute_scope_inputs["market"]
    with pytest.raises(ResearchPackageError, match="缺文件"):
        dict(load_research_package(package_root, documents=read_package_documents(package_root)).minute_scope_inputs)
    assert len(loads) == 2


@pytest.mark.parametrize("operation", ["workspace", "variant"])
def test_copy_entry_rejects_source_missing_file(tmp_path, package_root, operation):
    package = load_research_package(package_root)
    assert package.minute_scope_inputs["market"].calendar.policies
    (package_root / "minute-scopes/market/policies.parquet").unlink()
    manifest = tmp_path / "variants.yaml"
    manifest.write_text(yaml.safe_dump({
        "contract_version": "research-package-variant-set-v1",
        "base_package_hash": package.package_hash,
        "variants": [{"variant_id": "copy", "package_slug": "minute_copy",
                      "display_name": "分钟副本", "package_version": "1.0.0",
                      "graph_id": "minute.copy", "parameter_overrides": [
                          {"node_id": "features", "parameter_name": "lookback_bars", "value": 3},
                      ]}],
    }, allow_unicode=True), encoding="utf-8")
    with pytest.raises(ResearchPackageError, match="缺文件"):
        if operation == "workspace":
            initialize_workspace(tmp_path / "workspace", from_package=package_root)
        else:
            expand_research_package_variants(base_root=package_root,
                manifest_path=manifest, output_root=tmp_path / "variants")
    assert package.minute_scope_inputs["market"].calendar.policies


def test_publish_rejects_omitted_scope_inputs(tmp_path, publish_inputs):
    with pytest.raises(ValueError, match="分钟输入与节点声明不一致"):
        publish_operator_graph_research_plan(tmp_path / "missing-source-plan", **publish_inputs)
    assert not (tmp_path / "missing-source-plan").exists()


@pytest.mark.parametrize("bundle_kind", ["session", "rules"])
def test_scope_rejects_retired_capability_identity(bundle_kind):
    from research_pipeline.domain import (
        MinuteRuleSnapshotBundle, MinuteRuleSnapshotError, SessionPolicyBundle,
        SessionCalendarError, load_minute_rule_snapshot_bundle, load_session_policy_bundle,
    )

    bundle = load_session_policy_bundle() if bundle_kind == "session" else load_minute_rule_snapshot_bundle()
    payload = bundle.to_dict()
    payload["capability_binding"]["minute_capability_manifest_hash"] = "a2d3bdebba11b28e72076a29cf9d6e10ca0650822822da387460abb62a560cf9"
    parser = SessionPolicyBundle if bundle_kind == "session" else MinuteRuleSnapshotBundle
    error = SessionCalendarError if bundle_kind == "session" else MinuteRuleSnapshotError
    with pytest.raises(error, match="未绑定已发布分钟能力"):
        parser.from_dict(payload)
