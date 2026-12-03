from __future__ import annotations

import ast
import importlib

from mainline_boundary_helpers import (
    INVALID_RELATIVE_IMPORT,
    PACKAGE_DIR,
    iter_imported_modules,
    matches_module_prefix,
)

LAYER_ALLOWED_PREFIXES = {
    "platform": ("research_pipeline.platform",),
    "domain": ("research_pipeline.platform", "research_pipeline.domain"),
    "research": (
        "research_pipeline.platform",
        "research_pipeline.domain",
        "research_pipeline.research",
    ),
    "catalog": (
        "research_pipeline.platform",
        "research_pipeline.domain",
        "research_pipeline.catalog",
    ),
    "data_plane": (
        "research_pipeline.platform",
        "research_pipeline.domain",
        "research_pipeline.catalog",
        "research_pipeline.data_plane",
    ),
    "results": (
        "research_pipeline.platform",
        "research_pipeline.domain.minute_scope_input",
        "research_pipeline.data_plane",
        "research_pipeline.runtime",
        "research_pipeline.results",
    ),
    "evidence": (
        "research_pipeline.platform",
        "research_pipeline.domain",
        "research_pipeline.results",
        "research_pipeline.evidence",
    ),
    "packages": (
        "research_pipeline.platform",
        "research_pipeline.domain.time",
        "research_pipeline.domain.shared_futures",
        "research_pipeline.domain.trading",
        "research_pipeline.domain.strategy_declaration",
        "research_pipeline.domain.minute_request_scope",
        "research_pipeline.domain.minute_scope_input",
        "research_pipeline.domain.minute_rule_snapshots",
        "research_pipeline.domain.session_calendar",
        "research_pipeline.data_plane",
        "research_pipeline.evidence",
        "research_pipeline.research",
        "research_pipeline.results",
        "research_pipeline.packages",
    ),
    "extensions": (
        "research_pipeline.platform",
        "research_pipeline.extensions",
    ),
    "runtime": (
        "research_pipeline.platform",
        "research_pipeline.domain",
        "research_pipeline.research",
        "research_pipeline.catalog",
        "research_pipeline.data_plane",
        "research_pipeline.evidence",
        "research_pipeline.extensions",
        "research_pipeline.results.contracts",
        "research_pipeline.runtime",
    ),
    "application": (
        "research_pipeline.platform",
        "research_pipeline.domain",
        "research_pipeline.research",
        "research_pipeline.catalog",
        "research_pipeline.data_plane",
        "research_pipeline.evidence",
        "research_pipeline.results",
        "research_pipeline.runtime",
        "research_pipeline.application",
        "research_pipeline.packages",
        "research_pipeline.extensions",
        "research_pipeline.workspace",
    ),
    "operations": (
        "research_pipeline.platform",
        "research_pipeline.extensions",
        "research_pipeline.evidence",
        "research_pipeline.runtime",
        "research_pipeline.operations",
    ),
}
EXPECTED_PUBLIC_API = {
    "platform": {
        "BUILD_MANIFEST_VERSION",
        "CANONICAL_JSON_V1_VERSION",
        "DEPENDENCY_LOCK_VERSION",
        "TYPED_CANONICAL_V1_VERSION",
        "BuildManifest",
        "CanonicalEncodingError",
        "CausalTimeContractError",
        "CORE_FEATURE_TIME_COLUMNS",
        "CORE_LABEL_TIME_COLUMNS",
        "CURRENT_MINUTE_CAPABILITY_MANIFEST_HASH",
        "CURRENT_MINUTE_CAPABILITY_MANIFEST_REVISION",
        "MainlineError",
        "MINUTE_INTERVALS",
        "MINUTE_CAPABILITY_BINDING_VERSION",
        "MINUTE_CAPABILITY_MANIFEST_VERSION",
        "MINUTE_CAPABILITY_REQUIRED_CONSUMERS",
        "MinuteInventoryObservation",
        "MinuteAssetCoverage",
        "MinuteCapabilityInstrument",
        "MinuteCapabilityManifest",
        "MinuteCapabilityManifestError",
        "canonical_json",
        "dump_yaml_text",
        "error_code_for_exception",
        "fingerprint",
        "installed_distribution_digest",
        "load_build_manifest",
        "load_minute_capability_manifest",
        "load_yaml_text",
        "typed_canonical_bytes",
        "typed_canonical_hash",
        "validate_feature_time_facts",
        "validate_label_time_facts",
        "verify_dependency_distribution_lock",
    },
    "domain": {
        "CN_MARKET_TIMEZONE",
        "DomainContractError",
        "CorporateAction",
        "InstrumentKey",
        "CURRENT_MINUTE_RULE_BUNDLE_HASH",
        "CURRENT_MINUTE_RULE_COVERAGE_HASH",
        "MINUTE_RULE_BUNDLE_VERSION",
        "MinuteRuleBinding",
        "MinuteRuleResolver",
        "MinuteRuleSnapshot",
        "MinuteRuleSnapshotBundle",
        "MinuteRuleSnapshotError",
        "MinuteRuleSource",
        "SESSION_POLICY_BUNDLE_VERSION",
        "SESSION_POLICY_VERSION",
        "SessionCalendarError",
        "SessionCalendarResolver",
        "SessionInstrumentMetadata",
        "SessionPolicyBundle",
        "SessionPolicyRevision",
        "SessionSegment",
        "SessionSegmentTemplate",
        "PortfolioTarget",
        "PortfolioTargetEntry",
        "INSTRUMENT_KEY_VERSION",
        "PORTFOLIO_TARGET_VERSION",
        "TimeContractError",
        "TradingSessionCalendar",
        "TradingSession",
        "load_session_policy_bundle",
        "load_minute_rule_snapshot_bundle",
        "parse_session",
        "resolve_corporate_actions",
    },
    "research": {
        "ESTIMAND_SPEC_VERSION",
        "FEATURE_SET_ARTIFACT_VERSION",
        "HYPOTHESIS_SPEC_VERSION",
        "LABEL_ARTIFACT_VERSION",
        "RESEARCH_SEMANTICS_VERSION",
        "RESEARCH_TIME_WINDOW_VERSION",
        "EstimandSpec",
        "FeatureSetArtifact",
        "HypothesisSpec",
        "LabelArtifact",
        "ResearchSemantics",
        "ResearchSemanticsError",
        "ResearchTimeWindow",
    },
    "catalog": {
        "ADJUSTMENT_FACTOR_SNAPSHOT_VERSION",
        "ApprovalDecision",
        "CATALOG_CONTRACT_VERSION",
        "CatalogContract",
        "CatalogPreflight",
        "CompiledCatalog",
        "COMPILER_VERSION",
        "CatalogCoverageBaseline",
        "CatalogDriftError",
        "CatalogError",
        "CatalogFinancialSemanticsError",
        "CatalogParseError",
        "CatalogReferenceError",
        "CatalogSourceManifest",
        "DatasetContract",
        "DeclarativeCatalog",
        "DriftAttestation",
        "DriftFinding",
        "DuckDBSourceInspector",
        "FieldContract",
        "FieldFamilySource",
        "LOCK_FORMAT_VERSION",
        "MINUTE_DATASET_SEMANTICS_VERSION",
        "MINUTE_SOURCE_SEMANTICS_VERSION",
        "MinuteDatasetSemantics",
        "MinuteSourceSemantics",
        "AdjustmentDecisionAnchor",
        "AdjustmentFactorSegment",
        "AdjustmentFactorSnapshot",
        "PhysicalBindingContract",
        "PhysicalColumn",
        "PhysicalInventory",
        "ParquetSourceInspector",
        "PolicyContract",
        "TransformContract",
        "TransformDescriptor",
        "audit_cumulative_finance_semantics",
        "build_transform_manifest",
        "catalog_schema_bundle",
        "catalog_source_schema",
        "code_hash_for_transform",
        "compile_catalog",
        "describe_transform",
        "expand_field_family",
        "evaluate_current_drift",
        "load_contract_file",
        "load_contract_payload",
        "load_declarative_catalog",
        "require_approval",
        "render_catalog_docs",
        "validate_contract_set",
        "validate_transform_manifest",
        "verify_transform_implementation",
    },
    "runtime": {
        "AUDIT_ENVIRONMENT_VERSION",
        "CACHE_COMPATIBILITY_VERSION",
        "EXECUTION_IDENTITY_VERSION",
        "EXTERNAL_ARTIFACT_COMMIT_VERSION",
        "OPERATOR_DAG_RUN_VERSION",
        "RUNTIME_COMPLETION_METADATA_VERSION",

        "ArtifactRef",
        "AuditEnvironmentManifest",
        "CacheCompatibilityMode",
        "CacheCompatibilityProfile",
        "CheckpointExpectation",
        "CheckpointManifest",
        "CheckpointPolicy",
        "CheckpointStore",
        "DagSpec",
        "DeterminismContext",
        "Edge",
        "EventStore",
        "ExecutionIdentity",
        "ExternalArtifactCommit",
        "ExternalArtifactStore",
        "ExecutionMode",
        "ImplementationDescriptor",
        "ImplementationRegistry",
        "MemoryGovernor",
        "NodeSpec",
        "PartitionSpec",
        "PROJECT_RUNTIME_IDENTITY_VERSION",

        "ProjectRuntimeIdentity",
        "ProjectRuntimeInput",

        "ReadyCandidate",
        "ReservationLedger",
        "ResourceBudget",
        "ResourceCapacity",

        "RESOURCE_GOVERNOR_VERSION",

        "ResourceGovernor",
        "ResourceGovernorConfig",
        "ResourceLease",

        "ResourceToken",
        "ResourceUsageSampler",
        "ResourceVector",
        "RecoveryPlan",
        "RetryPolicy",
        "RuntimeAdmissionError",
        "RuntimeContractError",
        "RuntimeCompletionMetadata",
        "RuntimeErrorBase",
        "RuntimeExecutionService",
        "RuntimeEvent",
        "RuntimeGraphError",
        "RuntimeIntegrityError",
        "RuntimeProjection",
        "RuntimeRegistryError",
        "RuntimeNodeContext",
        "RuntimeNodeOutputs",
        "RuntimeNodeValue",
        "RuntimeStateError",
        "RuntimeWorkerError",

        "apply_event",
        "build_production_registry",
        "compile_production_dag",
        "derive_node_execution_id",
        "derive_partition_seed",
        "derive_run_id",
        "environment_fingerprint",
        "plan_rerun_from",
        "plan_resume",
        "plan_retry_node",
        "project_runtime_identity",
        "stable_partition_keys",
        "stable_partition_merge",
    },
    "results": {
        "DatasetFilter",
        "ResultSourceRevision",
        "QLIB_MODEL_INVENTORY_SCHEMA_ID",
        "RESULT_BUNDLE_VERSION",
        "RESULT_COMMITTED_NAME",
        "RESULT_INPUT_REVISION_VERSION",
        "RESULT_MANIFEST_NAME",
        "RESULT_REFERENCE_FILE",
        "RESULT_REF_VERSION",
        "RESULT_RUN_SUMMARY_VERSION",
        "RESULT_SPEC_VERSION",
        "RESULT_SUPPORT_FILE_VERSION",
        "RESULT_TABLE_MANIFEST_VERSION",
        "ResultAssembler",
        "ResultBundle",
        "ResultComparison",
        "ResultContext",
        "ResultContractError",
        "ResultInputRevision",
        "ResultMetric",
        "ResultOperatorResolver",
        "ResultReference",
        "ResultReport",
        "ResultRunSummary",
        "ResultSnapshot",
        "ResultSpec",
        "ResultStore",
        "ResultSupportFile",
        "ResultTableManifest",
        "ResultTableSpec",
        "build_result_report",
        "compare_results",
        "compile_result_spec",
        "export_result",
        "load_result_context",
        "metrics_from_snapshot",
        "render_result_report",
    },
    "evidence": {
        "EvidenceContractError",
    },
    "packages": {
        "LocalizationDecision",
        "MetricContract",
        "OPERATOR_GRAPH_BUILDER_ID",
        "OPERATOR_GRAPH_PACKAGE_VERSION",
        "OperatorGraphAdmission",
        "OperatorGraphPlan",
        "PACKAGE_CLAIM_LEVELS",
        "PACKAGE_FILES",
        "PackageClaimContract",
        "PackageDocuments",
        "PackageSource",
        "QueryCompileResult",
        "RecipeCompileResult",
        "RESEARCH_PACKAGE_VERSION",
        "ResearchPackage",
        "ResearchPackageError",
        "SOURCE_PROVENANCE_MODES",
        "SOURCE_PROVENANCE_VERSION",
        "SOURCE_SNAPSHOT_VERSION",
        "SourceProvenance",
        "compare_research_package_results",
        "compile_package_queries",
        "compile_research_package",
        "default_research_package_template",
        "initialize_research_package",
        "ingest_source_snapshot",
        "load_research_package",
        "read_package_documents",
        "registered_package_builders",
        "validate_package_result",
        "verify_package_source_provenance",
        "verify_source_snapshot",
    },
    "extensions": {
        "OPERATOR_CONTRACT_VERSION",
        "OPERATOR_GRAPH_ADMISSION_VERSION",
        "OPERATOR_GRAPH_RECIPE_VERSION",
        "PROJECT_OPERATOR_ABI_VERSION",
        "PROJECT_OPERATOR_BUNDLE_VERSION",
        "PROJECT_OPERATOR_DECLARATION_VERSION",
        "STRATEGY_CONTRACT_VERSION",
        "AdmittedOperatorGraph",
        "AdmittedProjectOperatorRegistry",
        "CompiledOperatorManifest",
        "ExtensionError",
        "InputBinding",
        "OperatorContractError",
        "OperatorDefinition",
        "OperatorGraphRecipe",
        "OperatorImplementationRef",
        "OperatorNodeRecipe",
        "OperatorSpec",
        "ParameterSpec",
        "ParameterType",
        "PortSpec",
        "ProjectArtifactCommit",
        "ProjectArtifactInput",
        "ProjectDirectoryCommit",
        "ProjectOperatorBundleManifest",
        "ProjectOperatorContext",
        "ProjectOperatorDeclaration",
        "ProjectOperatorImplementationToken",
        "ProjectOperatorPermissionProfile",
        "RegisteredOperatorBinding",
        "StrategyRole",
        "StrategySelection",
        "StrategySpec",
        "TrustedOperatorRegistry",
        "build_admitted_operator_registry",
        "build_project_model_adapter",
        "compile_operator_manifest",
        "compile_project_operator_bundle",
        "load_project_operator_declaration",
        "project_source_hash",
        "verify_project_operator_bundle",
    },
    "operations": {
        "DoctorFinding",
        "DoctorReport",
        "ArtifactGcError",
        "ArtifactGcPlan",
        "GcCandidate",
        "apply_artifact_gc",
        "plan_artifact_gc",
        "purge_artifact_quarantine",
        "run_research_doctor",
    },
}


def test_mainline_layers_only_import_same_or_lower_layers() -> None:
    for layer, allowed in LAYER_ALLOWED_PREFIXES.items():
        directory = PACKAGE_DIR / layer
        assert directory.is_dir()
        for path in directory.rglob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for module in iter_imported_modules(path, tree):
                assert module != INVALID_RELATIVE_IMPORT, (
                    f"{path} 使用了越过 research_pipeline 包根的相对导入"
                )
                if module == "research_pipeline" or module.startswith(
                    "research_pipeline."
                ):
                    assert matches_module_prefix(module, allowed), (
                        f"{layer} 层发生反向依赖: {path} -> {module}"
                    )


def test_package_modules_have_no_ast_import_cycle() -> None:
    package_root = PACKAGE_DIR / "packages"
    module_paths = {}
    for path in package_root.glob("*.py"):
        name = (
            "research_pipeline.packages"
            if path.name == "__init__.py"
            else f"research_pipeline.packages.{path.stem}"
        )
        module_paths[name] = path
    edges = {name: set() for name in module_paths}
    for name, path in module_paths.items():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        edges[name].update(
            imported
            for imported in iter_imported_modules(path, tree)
            if imported in module_paths and imported != name
        )

    compiler = "research_pipeline.packages.compiler"
    operator_graph = "research_pipeline.packages.operator_graph"
    assert operator_graph not in edges[compiler]
    assert compiler not in edges[operator_graph]

    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(module: str) -> None:
        assert module not in visiting, f"packages 包内出现 AST import 循环: {module}"
        if module in visited:
            return
        visiting.add(module)
        for dependency in edges[module]:
            visit(dependency)
        visiting.remove(module)
        visited.add(module)

    for module in edges:
        visit(module)


def test_directional_gate_rejects_research_dependency_from_platform() -> None:
    tree = ast.parse("from research_pipeline.research import ranking\n")
    modules = iter_imported_modules(PACKAGE_DIR / "platform" / "fixture.py", tree)

    assert "research_pipeline.research" in modules
    assert not matches_module_prefix(
        "research_pipeline.research",
        LAYER_ALLOWED_PREFIXES["platform"],
    )


def test_relative_import_resolver_handles_nested_and_invalid_levels() -> None:
    nested = ast.parse("from .time import TimeContractError\n")
    invalid = ast.parse("from ...v2 import contracts\n")

    assert "research_pipeline.domain.time" in iter_imported_modules(
        PACKAGE_DIR / "domain" / "models.py",
        nested,
    )
    assert INVALID_RELATIVE_IMPORT in iter_imported_modules(
        PACKAGE_DIR / "domain" / "models.py",
        invalid,
    )


def test_mainline_package_roots_have_explicit_version_free_public_api() -> None:
    for layer, expected in EXPECTED_PUBLIC_API.items():
        module = importlib.import_module(f"research_pipeline.{layer}")
        assert set(module.__all__) == expected
        assert all(hasattr(module, name) for name in expected)
        assert all("V2" not in name for name in expected)


def test_retired_result_verification_modules_are_absent() -> None:
    retired = (
        "evidence/verification_result.py", "evidence/result_financial_oracle.py",
        "evidence/claims.py", "evidence/facets.py", "evidence/validity.py",
        "evidence/validity_recompute.py", "extensions/verifier_bundle.py",
        "extensions/verifier_admission.py",
    )
    assert not [name for name in retired if (PACKAGE_DIR / name).exists()]
    assert not list((PACKAGE_DIR / "evidence/financial_oracle").rglob("*.py"))
