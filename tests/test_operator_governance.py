"""通用算子晋级和项目扩展边界测试。"""

from dataclasses import replace
import inspect
from pathlib import Path
import re
import shutil

import pytest
import yaml

from tools.capability_policy import (
    load_remediation_baseline,
    refresh_remediation_baseline,
)
from research_pipeline.cli import discovery as discovery_module
from tools import operator_promotion as promotion_orchestration
from tools.operator_promotion import (
    validate_approved_operator_promotion,
    validate_mainline_operator_promotion_evidence,
)
from research_pipeline.extensions import (
    ExtensionError,
    OperatorDefinition,
    OperatorSpec,
    compile_operator_manifest,
)
from research_pipeline.extensions.governance import (
    OperatorPromotionReview,
    validate_framework_implementation_boundary,
    validate_project_dependency_lock,
)
from research_pipeline.platform.metric_contracts import (
    BUILTIN_METRIC_IDENTITIES,
    build_mainline_metric_registry,
)
from research_pipeline.platform.semantic_governance import (
    APPROVED_BUILTIN_SEMANTIC_IDENTITIES,
    SemanticGovernanceError,
    SemanticPromotionReview,
    validate_public_semantic_inventory,
)
from research_pipeline.runtime.operator_definition_factory import _definition
from research_pipeline.runtime.operator_definitions import (
    build_mainline_operator_manifest,
)
from research_pipeline.runtime.operator_promotion import (
    BUILTIN_ARTIFACT_TYPE_IDENTITIES,
    BUILTIN_OPERATOR_IDENTITIES,
    operator_identity,
    operator_mainline_governance,
    validate_mainline_operator_promotions,
)
from research_pipeline.runtime.operator_registry import (
    build_mainline_operator_registry,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
LOCAL_PROJECTS = REPOSITORY_ROOT / "research_pipeline/research_packages/projects"
EVIDENCE_ROOT = Path(__file__).resolve().parent
ORACLE_ANCHOR = (
    "test_operator_governance.py::"
    "test_data_columnar_materialize_promotion_oracle_anchor"
)
ATTACK_ANCHOR = (
    "test_operator_governance.py::"
    "test_data_columnar_materialize_promotion_attack_anchor"
)
MINUTE_SCAN_ORACLE_ANCHOR = (
    "test_operator_governance.py::"
    "test_data_minute_scan_promotion_oracle_anchor"
)
MINUTE_SCAN_ATTACK_ANCHOR = (
    "test_operator_governance.py::"
    "test_data_minute_scan_promotion_attack_anchor"
)


def test_public_operator_review_requires_heterogeneous_reuse_and_attacks() -> None:
    review = OperatorPromotionReview(
        operator_id="research.rank.stable",
        operator_version="1.0.0",
        implementation_id="research.rank.stable.v1",
        module_name="research_pipeline.research.minute_operators",
        definition_hash="a" * 64,
        status="approved",
        reuse_projects=("equity-quality", "etf-volatility"),
        oracle_ids=("rank-oracle-v1",),
        attack_ids=("future-value-attack-v1",),
        heterogeneous_reuse_confirmed=True,
        generic_semantics_confirmed=True,
    )
    assert review.is_public is True
    assert review.to_dict()["contract_version"] == "research-operator-promotion-v2"
    assert "producer_id" not in review.to_dict()
    assert "trust_domain" not in review.to_dict()


def test_project_specific_candidate_cannot_be_promoted() -> None:
    with pytest.raises(ExtensionError, match="不得依赖项目"):
        OperatorPromotionReview(
            operator_id="research.smallcap.grid",
            operator_version="1.0.0",
            implementation_id="research.smallcap.grid.v1",
            module_name="project_extensions.smallcap.operator",
            definition_hash="b" * 64,
            status="approved",
            reuse_projects=("e004", "equity-quality"),
            oracle_ids=("oracle-v1",),
            attack_ids=("attack-v1",),
            heterogeneous_reuse_confirmed=True,
            generic_semantics_confirmed=True,
        )


def test_candidate_status_does_not_make_operator_public() -> None:
    review = OperatorPromotionReview(
        operator_id="research.event.window",
        operator_version="1.0.0",
        implementation_id="research.event.window.v1",
        module_name="project_extensions.analyst_revision.operator",
        definition_hash="c" * 64,
        status="candidate",
        reuse_projects=("analyst-revision",),
        oracle_ids=(),
        attack_ids=(),
        heterogeneous_reuse_confirmed=False,
        generic_semantics_confirmed=False,
    )
    assert review.is_public is False


def test_core_implementation_rejects_project_and_reference_dependencies() -> None:
    with pytest.raises(ExtensionError, match="不得依赖项目"):
        validate_framework_implementation_boundary(
            implementation_scope="core",
            implementation_id="research.general.rank.v1",
            module_name="research_pipeline.research.minute_operators",
            dependency_modules=("research_pipeline.project_extensions.e004",),
        )


def test_project_extension_cannot_import_framework_by_dependency_lock() -> None:
    with pytest.raises(ExtensionError, match="反向依赖框架"):
        validate_project_dependency_lock(("research_pipeline",))


def test_valid_public_and_project_boundaries_are_distinct() -> None:
    validate_framework_implementation_boundary(
        implementation_scope="core",
        implementation_id="research.rank.stable.v1",
        module_name="research_pipeline.research.minute_operators",
        dependency_modules=("research_pipeline.platform.canonical",),
    )
    validate_framework_implementation_boundary(
        implementation_scope="project",
        implementation_id="project.operator.fixture.v1",
        module_name="project_extensions.fixture.operator",
    )


def test_framework_source_has_no_e004_grid_defaults() -> None:
    root = Path(__file__).parents[1] / "src/research_pipeline"
    text = "\n".join(
        path.read_text(encoding="utf-8") for path in root.rglob("*.py")
    )
    assert re.search(r"(?<![0-9a-f])5[\s,_]?040(?![0-9a-f])", text) is None
    assert "e004" not in text.lower()
    assert "smallcap200_real_cost" not in text
    assert "all_sh_sz" not in text


def test_definition_factory_requires_explicit_implementation_scope() -> None:
    parameter = inspect.signature(_definition).parameters["implementation_scope"]
    assert parameter.default is inspect.Parameter.empty


def test_current_manifest_has_closed_approved_inventory() -> None:
    manifest = build_mainline_operator_manifest()
    identities = {operator_identity(item) for item in manifest.definitions}
    statuses = [
        operator_mainline_governance(item)["mainline_classification"]
        for item in manifest.definitions
    ]
    assert len(BUILTIN_OPERATOR_IDENTITIES) == statuses.count("builtin") == 20
    assert identities == BUILTIN_OPERATOR_IDENTITIES
    assert set(statuses) == {"builtin"}




@pytest.mark.parametrize(
    "semantic_kind",
    (
        "artifact_type",
        "metric",
        "result_schema",
        "workflow_profile",
    ),
)
def test_renamed_public_semantic_identity_requires_approved_promotion(
    semantic_kind: str,
) -> None:
    approved = APPROVED_BUILTIN_SEMANTIC_IDENTITIES[semantic_kind]
    with pytest.raises(
        SemanticGovernanceError,
        match="缺少 approved promotion record",
    ):
        validate_public_semantic_inventory(
            semantic_kind,
            (*approved, "renamed.project.specialization"),
            builtin_identities=approved,
        )


def test_builtin_inventory_expansion_cannot_self_approve() -> None:
    approved = APPROVED_BUILTIN_SEMANTIC_IDENTITIES["metric"]
    expanded = (*approved, "project.specialized_score@1.0.0")
    with pytest.raises(SemanticGovernanceError, match="缺少逐项批准"):
        validate_public_semantic_inventory(
            "metric",
            expanded,
            builtin_identities=expanded,
        )








def test_approved_public_semantic_promotion_requires_generic_evidence() -> None:
    review = SemanticPromotionReview(
        semantic_kind="result_schema",
        identity="research.public.cross-project.v1",
        status="approved",
        reuse_projects=("equity_quality", "futures_momentum"),
        oracle_ids=("cross-project-schema-oracle",),
        attack_ids=("project-shape-rename-attack",),
        heterogeneous_reuse_confirmed=True,
        generic_semantics_confirmed=True,
    )
    validate_public_semantic_inventory(
        "result_schema",
        (*APPROVED_BUILTIN_SEMANTIC_IDENTITIES["result_schema"], review.identity),
        builtin_identities=APPROVED_BUILTIN_SEMANTIC_IDENTITIES["result_schema"],
        reviews=(review,),
    )


def test_public_operator_discovery_does_not_read_private_promotion_evidence(
    monkeypatch,
) -> None:
    def reject(*_args, **_kwargs) -> None:
        raise AssertionError("普通发现不读取外部晋级证据")

    monkeypatch.setattr(
        promotion_orchestration,
        "validate_mainline_operator_promotion_evidence",
        reject,
    )
    payload = discovery_module.operator_list()
    assert payload["items"]
    discovery_module.operator_describe(payload["items"][0]["operator_id"])


def test_promotion_evidence_requires_explicit_external_roots(monkeypatch) -> None:
    definition = build_mainline_operator_manifest().require_operator("data.columnar.materialize", "1.0.0")
    review = _review_for(definition, projects=("study_one", "study_two"))
    monkeypatch.setattr(promotion_orchestration, "MAINLINE_OPERATOR_PROMOTION_REVIEWS", (review,))
    with pytest.raises(ExtensionError, match="必须显式提供"):
        validate_mainline_operator_promotion_evidence()


def test_promotion_evidence_accepts_external_project_and_test_roots(tmp_path) -> None:
    definition = build_mainline_operator_manifest().require_operator("data.columnar.materialize", "1.0.0")
    review = _review_for(
        definition, projects=("study_one", "study_two"),
        oracle_ids=("test_promotion.py::test_oracle",),
        attack_ids=("test_promotion.py::test_attack",),
    )
    projects = {}
    template = REPOSITORY_ROOT / "research_pipeline/research_packages/_TEMPLATE"
    for name in review.reuse_projects:
        project = tmp_path / name
        source = (template if name == "study_one" else
                  REPOSITORY_ROOT / "research_pipeline/research_packages/references/minute_stock_session")
        shutil.copytree(source, project)
        package_path = project / "package.yaml"
        package = yaml.safe_load(package_path.read_text(encoding="utf-8"))
        package["package_slug"] = name
        package_path.write_text(yaml.safe_dump(package, allow_unicode=True), encoding="utf-8")
        projects[name] = project
    second = projects["study_two"] / "spec/research.yaml"
    evidence = tmp_path / "checks"
    evidence.mkdir()
    (evidence / "test_promotion.py").write_text(
        'def test_oracle():\n    assert "data.columnar.materialize"\n\n'
        'def test_attack():\n    assert "data.columnar.materialize"\n', encoding="utf-8",
    )
    validate_approved_operator_promotion(
        review, definition, project_roots=projects, evidence_root=evidence,
        admission=build_mainline_operator_registry(),
    )
    with pytest.raises(ExtensionError, match="缺少显式目录"):
        validate_approved_operator_promotion(
            review, definition, project_roots={"study_one": projects["study_one"]},
            evidence_root=evidence, admission=build_mainline_operator_registry(),
        )
    (evidence / "test_promotion.py").write_text(
        'def test_oracle():\n    assert "data.columnar.materialize"\n\n'
        'def test_attack():\n    assert "data.columnar.materialize" == "wrong"\n', encoding="utf-8",
    )
    with pytest.raises(ExtensionError, match="测试未通过"):
        validate_approved_operator_promotion(
            review, definition, project_roots=projects,
            evidence_root=evidence, admission=build_mainline_operator_registry(),
        )
    second.write_bytes((projects["study_one"] / "spec/research.yaml").read_bytes())
    same_graph_package = yaml.safe_load((projects["study_one"] / "package.yaml").read_text(encoding="utf-8"))
    same_graph_package["package_slug"] = "study_two"
    (projects["study_two"] / "package.yaml").write_text(
        yaml.safe_dump(same_graph_package, allow_unicode=True), encoding="utf-8")
    with pytest.raises(ExtensionError, match="算子图同形"):
        validate_approved_operator_promotion(
            review, definition, project_roots=projects,
            evidence_root=evidence, admission=build_mainline_operator_registry(),
        )


def test_builtin_definition_drift_or_removal_requires_inventory_review() -> None:
    manifest = build_mainline_operator_manifest()
    builtin = manifest.require_operator("data.columnar.materialize", "1.0.0")
    changed = _changed_definition(builtin)
    assert changed.definition_hash != builtin.definition_hash

    without_builtin = tuple(
        item for item in manifest.definitions if item is not builtin
    )
    with pytest.raises(ExtensionError, match="不可静默删除"):
        validate_mainline_operator_promotions(
            compile_operator_manifest(without_builtin)
        )


def test_unapproved_new_definition_cannot_enter_mainline_manifest() -> None:
    current = build_mainline_operator_manifest()
    definition = current.definitions[0]
    renamed = _renamed_definition(definition, "data.catalog.unapproved")
    manifest = compile_operator_manifest((*current.definitions, renamed))
    with pytest.raises(ExtensionError, match="缺少 approved promotion record"):
        validate_mainline_operator_promotions(manifest)


def test_candidate_review_does_not_authorize_public_manifest() -> None:
    current = build_mainline_operator_manifest()
    definition = current.definitions[0]
    renamed = _renamed_definition(definition, "data.catalog.candidate")
    review = _review_for(
        renamed,
        status="candidate",
        projects=("analyst_revision_event_study",),
        oracle_ids=(),
        attack_ids=(),
    )
    with pytest.raises(ExtensionError, match="candidate/rejected"):
        validate_mainline_operator_promotions(
            compile_operator_manifest((*current.definitions, renamed)),
            reviews=(review,),
        )


def test_unapproved_operator_cannot_bypass_mainline_promotion() -> None:
    current = build_mainline_operator_manifest()
    definition = current.definitions[0]
    renamed = _renamed_definition(definition, "data.catalog.baseline-bypass")
    with pytest.raises(ExtensionError, match="缺少 approved promotion record"):
        validate_mainline_operator_promotions(
            compile_operator_manifest((*current.definitions, renamed))
        )


def test_data_columnar_materialize_promotion_oracle_anchor() -> None:
    definition = build_mainline_operator_manifest().require_operator(
        "data.columnar.materialize", "1.0.0"
    )
    assert definition.output_schema[0].artifact_type == "data.columnar-bundle.v1"


def test_data_columnar_materialize_promotion_attack_anchor() -> None:
    with pytest.raises(ExtensionError, match="不得依赖项目"):
        validate_framework_implementation_boundary(
            implementation_scope="core",
            implementation_id="data.columnar.materialize.v1",
            module_name="research_pipeline.data_plane.service",
            dependency_modules=("research_pipeline.research_packages.e004",),
        )


def test_data_minute_scan_promotion_oracle_anchor() -> None:
    definition = build_mainline_operator_manifest().require_operator(
        "data.minute.scan", "1.0.0"
    )
    assert definition.implementation_ref.implementation_scope == "core"


def test_data_minute_scan_promotion_attack_anchor() -> None:
    with pytest.raises(ExtensionError, match="不得依赖项目"):
        validate_framework_implementation_boundary(
            implementation_scope="core",
            implementation_id="data.minute.scan.v1",
            module_name="research_pipeline.runtime.adapters.minute_data",
            dependency_modules=("research_pipeline.project_extensions.minute",),
        )


def _synthetic_reuse_projects(tmp_path: Path) -> dict[str, Path]:
    import shutil
    import yaml

    examples = REPOSITORY_ROOT / "research_pipeline/examples"
    mapping: dict[str, Path] = {}
    for slug, src_name in (
        ("alpha_cross_section_study", "equity_cross_section"),
        ("beta_etf_momentum_study", "etf_time_series"),
    ):
        dest = tmp_path / slug
        shutil.copytree(examples / src_name / "package", dest)
        pkg_file = dest / "package.yaml"
        pkg = yaml.safe_load(pkg_file.read_text(encoding="utf-8"))
        pkg["package_slug"] = slug
        pkg_file.write_text(yaml.safe_dump(pkg, allow_unicode=True, sort_keys=False), encoding="utf-8")
        mapping[slug] = dest
    return mapping


def test_retired_project_cannot_authorize_public_operator_promotion(tmp_path: Path) -> None:
    projects = _synthetic_reuse_projects(tmp_path)
    definition = build_mainline_operator_manifest().require_operator(
        "data.columnar.materialize", "1.0.0"
    )
    review = _review_for(definition, projects=tuple(projects))
    with pytest.raises(ExtensionError, match="无法由当前 registry 编译"):
        validate_approved_operator_promotion(
            review,
            definition,
            project_roots=projects,
            evidence_root=EVIDENCE_ROOT,
            admission=build_mainline_operator_registry(),
        )


def test_fixture_project_cannot_satisfy_promotion_reuse() -> None:
    definition = build_mainline_operator_manifest().require_operator(
        "data.columnar.materialize", "1.0.0"
    )
    review = _review_for(
        definition,
        projects=(
            "alpha_cross_section_study",
            "fixture_cn_equity_quality_quintile",
        ),
    )
    with pytest.raises(ExtensionError, match="fixture/reference/example"):
        validate_approved_operator_promotion(
            review,
            definition,
            project_roots={name: LOCAL_PROJECTS / name for name in review.reuse_projects},
            evidence_root=EVIDENCE_ROOT,
            admission=build_mainline_operator_registry(),
        )


def test_missing_or_non_consuming_reuse_project_is_rejected(tmp_path: Path) -> None:
    projects = _synthetic_reuse_projects(tmp_path)
    manifest = build_mainline_operator_manifest()
    materialize = manifest.require_operator("data.columnar.materialize", "1.0.0")
    missing = _review_for(
        materialize,
        projects=("aaa_does_not_exist", "beta_etf_momentum_study"),
    )
    with pytest.raises(ExtensionError, match="项目不存在"):
        validate_approved_operator_promotion(
            missing,
            materialize,
            project_roots={"aaa_does_not_exist": tmp_path / "aaa_does_not_exist", "beta_etf_momentum_study": projects["beta_etf_momentum_study"]},
            evidence_root=EVIDENCE_ROOT,
            admission=build_mainline_operator_registry(),
        )

    minute_scan = manifest.require_operator("data.minute.scan", "1.0.0")
    non_consuming = _review_for(
        minute_scan,
        projects=tuple(projects),
        oracle_ids=(MINUTE_SCAN_ORACLE_ANCHOR,),
        attack_ids=(MINUTE_SCAN_ATTACK_ANCHOR,),
    )
    with pytest.raises(ExtensionError, match="未实际消费目标算子|无法由当前 registry 编译"):
        validate_approved_operator_promotion(
            non_consuming,
            minute_scan,
            project_roots=projects,
            evidence_root=EVIDENCE_ROOT,
            admission=build_mainline_operator_registry(),
        )


def test_uncompilable_reuse_project_and_missing_evidence_are_rejected(tmp_path: Path) -> None:
    projects = _synthetic_reuse_projects(tmp_path)
    definition = build_mainline_operator_manifest().require_operator(
        "data.columnar.materialize", "1.0.0"
    )
    review = _review_for(definition, projects=tuple(projects))
    admission = _FailSecondAdmission(build_mainline_operator_registry())
    with pytest.raises(ExtensionError, match="无法由当前 registry 编译"):
        validate_approved_operator_promotion(
            review,
            definition,
            project_roots=projects,
            evidence_root=EVIDENCE_ROOT,
            admission=admission,
        )

    missing_evidence = replace(review, oracle_ids=("missing-oracle-v1",))
    with pytest.raises(ExtensionError, match="必须引用证据根内 pytest 节点"):
        validate_approved_operator_promotion(
            missing_evidence,
            definition,
            project_roots=projects,
            evidence_root=EVIDENCE_ROOT,
            admission=build_mainline_operator_registry(),
        )


def _review_for(
    definition: OperatorDefinition,
    *,
    status: str = "approved",
    projects: tuple[str, ...],
    oracle_ids: tuple[str, ...] = (ORACLE_ANCHOR,),
    attack_ids: tuple[str, ...] = (ATTACK_ANCHOR,),
) -> OperatorPromotionReview:
    reference = definition.implementation_ref
    return OperatorPromotionReview(
        operator_id=definition.name,
        operator_version=definition.version,
        implementation_id=reference.implementation_id,
        module_name=reference.module_name,
        definition_hash=definition.definition_hash,
        status=status,
        reuse_projects=tuple(sorted(projects)),
        oracle_ids=tuple(sorted(oracle_ids)),
        attack_ids=tuple(sorted(attack_ids)),
        heterogeneous_reuse_confirmed=status == "approved",
        generic_semantics_confirmed=status == "approved",
    )


def _renamed_definition(
    definition: OperatorDefinition,
    operator_id: str,
) -> OperatorDefinition:
    specification = definition.operator_spec
    renamed_specification = OperatorSpec.build(
        operator_id=operator_id,
        operator_version=specification.operator_version,
        input_ports=specification.input_ports,
        output_ports=specification.output_ports,
        parameters=specification.parameters,
        strategy_roles=specification.strategy_roles,
        resource_profile=dict(specification.resource_profile),
        determinism_mode=specification.determinism_mode,
        seed_policy=specification.seed_policy,
        code_hash=specification.code_hash,
        pit_capabilities=specification.pit_capabilities,
    )
    suffix = operator_id.rsplit(".", 1)[-1]
    return OperatorDefinition.build(
        operator_spec=renamed_specification,
        implementation_ref=replace(
            definition.implementation_ref,
            implementation_id=(
                f"{definition.implementation_ref.implementation_id}.{suffix}"
            ),
        ),
        runtime_adapter_ref=replace(
            definition.runtime_adapter_ref,
            adapter_id=f"{definition.runtime_adapter_ref.adapter_id}.{suffix}",
        ),
        cache_profile_ref=definition.cache_profile_ref,
        cache_compatibility_mode=definition.cache_compatibility_mode,
        resource_hint_ref=f"resource.{operator_id}@{definition.version}",
        partition_keys=definition.partition_keys,
    )


def _changed_definition(definition: OperatorDefinition) -> OperatorDefinition:
    return OperatorDefinition.build(
        operator_spec=definition.operator_spec,
        implementation_ref=definition.implementation_ref,
        runtime_adapter_ref=definition.runtime_adapter_ref,
        cache_profile_ref=definition.cache_profile_ref,
        cache_compatibility_mode=definition.cache_compatibility_mode,
        resource_hint_ref=f"{definition.resource_hint_ref}.drifted",
        partition_keys=definition.partition_keys,
    )


class _FailSecondAdmission:
    def __init__(self, delegate) -> None:
        self._delegate = delegate
        self.registry_hash = delegate.registry_hash
        self._calls = 0

    def admit(self, recipe):
        self._calls += 1
        if self._calls == 2:
            raise ExtensionError("测试注入的第二项目编译失败")
        return self._delegate.admit(recipe)

    def require_operator(self, operator_id: str, operator_version: str):
        return self._delegate.require_operator(operator_id, operator_version)




def test_public_production_registries_keep_explicit_builtin_ownership() -> None:
    manifest = build_mainline_operator_manifest()
    artifact_types = {port.artifact_type for definition in manifest.definitions
                      for port in (*definition.input_schema, *definition.output_schema)}
    assert artifact_types == BUILTIN_ARTIFACT_TYPE_IDENTITIES
    metrics = build_mainline_metric_registry()
    assert {item.metric_ref for item in metrics.definitions} == BUILTIN_METRIC_IDENTITIES

