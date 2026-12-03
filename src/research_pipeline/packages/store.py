"""研究包固定目录、严格声明读取与原子初始化。"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cached_property
from types import MappingProxyType
from importlib.resources import files
from pathlib import Path
import shutil
import json
import stat

import yaml

from research_pipeline.platform.canonical import dump_yaml_text, load_yaml_text

from .models import LocalizationDecision, MetricContract, PackageClaimContract, PackageSource, ResearchPackage, ResearchPackageError, SourceProvenance
from .constants import OPERATOR_GRAPH_BUILDER_ID


PACKAGE_FILES = ("package.yaml", "sources/sources.yaml", "localization.yaml", "spec/research.yaml")
SINGLE_PACKAGE_FILE = "research_package.yaml"
_SINGLE_SECTIONS = dict(zip(PACKAGE_FILES, ("package", "sources", "localization", "spec")))


@dataclass(frozen=True)
class PackageDocuments:
    """一次包处理的声明事实，仅供读取；不授予加载或准入资格。"""

    root: Path
    _payloads: Mapping[str, dict[str, object]]
    _errors: Mapping[str, str]

    def raw_declaration(self, name: str) -> dict[str, object]:
        """返回声明原文结构，写回方在修改前复制需要的部分。"""
        return _load_yaml(self.root, name, documents=self)

    def declaration(self, root: Path, name: str) -> dict[str, object]:
        """读取本次解析的声明，按文件合同补齐省略项。"""
        payload = _load_yaml(root, name, documents=self)
        if name == "package.yaml":
            return {"builder_id": OPERATOR_GRAPH_BUILDER_ID, **payload}
        if name != "spec/research.yaml":
            return payload
        spec = dict(payload)
        requests = spec.get("requests")
        if isinstance(requests, list):
            spec["requests"] = [{"filters": [], "limit": None, **item} if isinstance(item, dict) else item
                                for item in requests]
        graph = spec.get("graph")
        if isinstance(graph, dict) and isinstance(graph.get("nodes"), list):
            nodes = [{"inputs": [], "parameters": {}, "strategies": [], **item} if isinstance(item, dict) else item
                     for item in graph["nodes"]]
            spec["graph"] = {**graph, "nodes": nodes}
        return spec

    @cached_property
    def minute_scope_inputs(self):
        spec = self._payloads.get("spec/research.yaml", {})
        return _load_minute_scopes(self.root, spec)


class _DeferredMinuteScopes(Mapping):
    """首次消费规则时加载，同次声明读取共享加载结果。"""

    def __init__(self, documents):
        self.documents = documents

    def __getitem__(self, key):
        return self.documents.minute_scope_inputs[key]

    def __iter__(self):
        return iter(self.documents.minute_scope_inputs)

    def __len__(self):
        return len(self.documents.minute_scope_inputs)


def read_package_documents(root: str | Path) -> PackageDocuments:
    """各文件只解析一次，保留所有读取错误供 lint 聚合。"""
    directory = Path(root).resolve()
    payloads, errors = {}, {}
    if package_declaration_files(directory) == (SINGLE_PACKAGE_FILE,):
        payload = _load_yaml(directory, SINGLE_PACKAGE_FILE)
        _exact(payload, set(_SINGLE_SECTIONS.values()), SINGLE_PACKAGE_FILE)
        for name, section in _SINGLE_SECTIONS.items():
            part = payload[section]
            expected = list if section in {"sources", "localization"} else dict
            if not isinstance(part, expected):
                kind = "列表" if expected is list else "映射"
                raise ResearchPackageError(f"{SINGLE_PACKAGE_FILE} 的 {section} 必须是{kind}")
            payloads[name] = ({"sources": part} if section == "sources" else
                              {"decisions": part} if section == "localization" else part)
        return PackageDocuments(directory, MappingProxyType(payloads), MappingProxyType(errors))
    for name in PACKAGE_FILES:
        try:
            payloads[name] = _load_yaml(directory, name)
        except ResearchPackageError as exc:
            errors[name] = str(exc)
    return PackageDocuments(directory, MappingProxyType(payloads), MappingProxyType(errors))


def package_declaration_files(root: Path) -> tuple[str, ...]:
    single = root / SINGLE_PACKAGE_FILE
    if single.exists() or single.is_symlink():
        if any((root / name).exists() or (root / name).is_symlink() for name in PACKAGE_FILES):
            raise ResearchPackageError("不能同时存在 research_package.yaml 和四文件拆分声明，请只保留一种布局")
        return (SINGLE_PACKAGE_FILE,)
    return PACKAGE_FILES


def _pack_single_document(payloads):
    return dict(zip(_SINGLE_SECTIONS.values(), (
        payloads["package.yaml"], payloads["sources/sources.yaml"]["sources"],
        payloads["localization.yaml"]["decisions"], payloads["spec/research.yaml"],
    )))


def package_document_updates(
    root: Path, changes: Mapping[str, dict[str, object]], *, documents: PackageDocuments,
) -> Mapping[str, dict[str, object]]:
    """将逻辑声明的更新映射到当前布局中的实际文件。"""
    if package_declaration_files(root) == PACKAGE_FILES:
        return changes
    payloads = {name: documents.raw_declaration(name) for name in PACKAGE_FILES}
    payloads.update(changes)
    return {SINGLE_PACKAGE_FILE: _pack_single_document(payloads)}


def load_research_package(root: str | Path, *, documents: PackageDocuments | None = None) -> ResearchPackage:
    directory = Path(root).resolve()
    if documents is None:
        documents = read_package_documents(directory)
    package = documents.declaration(directory, "package.yaml")
    source_payload = documents.declaration(directory, "sources/sources.yaml")
    localization_payload = documents.declaration(directory, "localization.yaml")
    spec_payload = documents.declaration(directory, "spec/research.yaml")
    _exact(package, _PACKAGE_KEYS, "package.yaml")
    if package.get("builder_id") == OPERATOR_GRAPH_BUILDER_ID or package_declaration_files(directory) == (SINGLE_PACKAGE_FILE,):
        _validate_declarative_layout(directory)
    _exact(source_payload, {"sources"}, "sources/sources.yaml")
    _exact(localization_payload, {"decisions"}, "localization.yaml")
    sources = tuple(_load_source(item) for item in _typed_list(source_payload["sources"], "sources/sources.yaml.sources"))
    localizations = tuple(
        _load_localization(item)
        for item in _typed_list(localization_payload["decisions"], "localization.yaml.decisions")
    )
    metric_contract = _load_metric_contract(package["metric_contract"])
    claim_contract = _load_claim_contract(package["claim_contract"])
    result = ResearchPackage.build(
        package_slug=package["package_slug"],
        display_name=package["display_name"],
        package_version=package["package_version"],
        builder_id=package["builder_id"],
        sources=sources,
        localizations=localizations,
        metric_contract=metric_contract,
        claim_contract=claim_contract,
        spec_payload=spec_payload,
    )
    object.__setattr__(result, "minute_scope_inputs", _DeferredMinuteScopes(documents))
    return result


def _load_minute_scopes(directory, spec):
    from .minute_scope_admission import load_graph_minute_scopes

    graph = spec.get("graph", {})
    parameters = (node.get("parameters", {}) for node in graph.get("nodes", ())) if isinstance(graph, Mapping) else ()
    try:
        return MappingProxyType(load_graph_minute_scopes(directory, parameters))
    except (ValueError, OSError) as exc:
        raise ResearchPackageError(f"分钟列式输入无效: {exc}") from exc


def initialize_research_package(destination: str | Path, *, single_file: bool = False) -> Path:
    """从安装包资源原子初始化，目标存在时失败关闭。"""
    target = Path(destination).resolve()
    if target.exists():
        raise ResearchPackageError("ResearchPackage 目标目录已存在")
    temporary = target.with_name(f".{target.name}.tmp")
    if temporary.exists():
        raise ResearchPackageError("ResearchPackage 临时目录已存在")
    temporary.mkdir(parents=True)
    try:
        template = default_research_package_template()
        if single_file:
            combined = _pack_single_document({name: load_yaml_text(content) for name, content in template.items()})
            template = {SINGLE_PACKAGE_FILE: dump_yaml_text(combined)}
        for relative_path, content in template.items():
            output = (temporary / relative_path).resolve()
            output.relative_to(temporary)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(content, encoding="utf-8")
        validate_research_package_layout(temporary)
        temporary.replace(target)
    except Exception:
        shutil.rmtree(temporary, ignore_errors=True)
        raise
    return target


def validate_research_package_layout(root: str | Path, *, documents: PackageDocuments | None = None) -> None:
    """校验草稿布局与声明格式，正式内容由严格加载器校验。"""
    directory = Path(root).resolve()
    _validate_declarative_layout(directory)
    documents = documents if documents is not None else read_package_documents(directory)
    for name in PACKAGE_FILES:
        _load_yaml(directory, name, documents=documents)


def default_research_package_template() -> Mapping[str, str]:
    root = files("research_pipeline.packages").joinpath("templates")
    try:
        return {relative_path: root.joinpath(*relative_path.split("/")).read_text(encoding="utf-8") for relative_path in PACKAGE_FILES}
    except (FileNotFoundError, OSError) as exc:
        raise ResearchPackageError("安装包内 ResearchPackage 模板缺失") from exc


def _load_yaml(root: Path, relative_path: str, *, documents: PackageDocuments | None = None) -> dict[str, object]:
    if documents is not None:
        if documents.root != root:
            raise ResearchPackageError("YAML 读取会话与研究包目录不一致")
        if relative_path in documents._errors:
            raise ResearchPackageError(documents._errors[relative_path])
        return documents._payloads[relative_path]
    path = root / relative_path
    try:
        if _is_link(path):
            raise ResearchPackageError("声明式 ResearchPackage 不允许符号链接或 junction")
        path.resolve().relative_to(root)
        text = path.read_text(encoding="utf-8")
        payload = load_yaml_text(text)
    except (ValueError, OSError, yaml.YAMLError) as exc:
        raise ResearchPackageError(f"无法读取 {relative_path}") from exc
    if not isinstance(payload, dict):
        raise ResearchPackageError(f"{relative_path} 顶层必须是映射")
    return payload


def _validate_declarative_layout(root: Path) -> None:
    allowed = set(package_declaration_files(root)) | {"README.md"}
    for path in root.rglob("*"):
        if _is_link(path):
            raise ResearchPackageError("声明式 ResearchPackage 不允许符号链接或 junction")
        relative = path.relative_to(root)
        if path.is_file() and relative.as_posix() not in allowed and relative.parts[0] != "minute-scopes":
            layout = "四个声明文件" if SINGLE_PACKAGE_FILE not in allowed else SINGLE_PACKAGE_FILE
            raise ResearchPackageError(f"声明式 ResearchPackage 只允许{layout}、README 和 minute-scopes 输入")


def _is_link(path: Path) -> bool:
    info = path.lstat()
    mount_tag = getattr(stat, "IO_REPARSE_TAG_MOUNT_POINT", 0)
    return stat.S_ISLNK(info.st_mode) or (
        mount_tag != 0 and getattr(info, "st_reparse_tag", 0) == mount_tag
    )


def _typed_list(value: object, field: str) -> list[object]:
    if isinstance(value, list) and not value:
        raise ResearchPackageError(f"{field} 必须是非空列表；请填写对应声明后重新运行 package lint")
    if not isinstance(value, list):
        raise ResearchPackageError(f"{field} 必须是非空列表")
    return value


def _load_source(value: object) -> PackageSource:
    if not isinstance(value, dict):
        raise ResearchPackageError("source 必须是映射")
    # 旧研究包没有 provenance；明确降级为仅引用，不把历史 content_hash 当作正文证明。
    expected = _SOURCE_KEYS | ({"provenance"} if "provenance" in value else set())
    source = dict(_typed_mapping(value, expected, "source"))
    provenance_payload = source.pop("provenance", None)
    if provenance_payload is None:
        provenance = SourceProvenance.citation_only()
    else:
        provenance = SourceProvenance(**_typed_mapping(provenance_payload, _PROVENANCE_KEYS, "source.provenance"))
    return PackageSource(**source, provenance=provenance)


def _load_localization(value: object) -> LocalizationDecision:
    item = _typed_mapping(value, _LOCALIZATION_KEYS, "localization")
    return LocalizationDecision(**{
        **item,
        "evidence_source_ids": _string_sequence(item["evidence_source_ids"], "localization.evidence_source_ids"),
    })


def _load_metric_contract(value: object) -> MetricContract:
    metric = _typed_mapping(value, _METRIC_KEYS, "metric_contract")
    semantics = metric["semantics"]
    if not isinstance(semantics, Mapping) or any(not isinstance(key, str) or not isinstance(value, str) for key, value in semantics.items()):
        raise ResearchPackageError("metric semantics 必须是字符串映射")
    return MetricContract.build(
        contract_id=metric["contract_id"], version=metric["version"],
        metrics=_string_sequence(metric["metrics"], "metric_contract.metrics"), semantics=semantics,
    )


def _load_claim_contract(value: object) -> PackageClaimContract:
    claim = _typed_mapping(value, _CLAIM_KEYS, "claim_contract")
    return PackageClaimContract.build(
        allowed_claim_levels=_string_sequence(claim["allowed_claim_levels"], "claim_contract.allowed_claim_levels"),
        max_claim_level=claim["max_claim_level"],
    )


def _typed_mapping(value: object, expected: set[str], field: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ResearchPackageError(f"{field} 必须是映射")
    _exact(value, expected, field)
    return value


def _string_sequence(value: object, field: str) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)) or not value or any(not isinstance(item, str) or not item.strip() for item in value):
        raise ResearchPackageError(f"{field} 必须是非空字符串序列")
    return tuple(value)


def _exact(value: object, expected: set[str], field: str) -> None:
    if not isinstance(value, dict) or set(value) != expected:
        raise ResearchPackageError(f"{field} schema 字段不完整或含未知字段")


_PACKAGE_KEYS = {"package_slug", "display_name", "package_version", "builder_id", "metric_contract", "claim_contract"}
_SOURCE_KEYS = {"source_id", "source_type", "title", "url", "accessed_at", "content_hash", "license_id", "status", "limitation"}
_PROVENANCE_KEYS = {"mode", "content_digest", "media_type", "snapshot_artifact_id", "snapshot_manifest_hash", "importer_id", "imported_at", "contract_version"}
_LOCALIZATION_KEYS = {"decision_id", "original_assumption", "local_market", "local_adaptation", "evidence_source_ids", "status", "claim_effect"}
_METRIC_KEYS = {"contract_id", "version", "metrics", "semantics"}
_CLAIM_KEYS = {"allowed_claim_levels", "max_claim_level"}


__all__ = ["PACKAGE_FILES", "PackageDocuments", "read_package_documents", "default_research_package_template", "initialize_research_package", "load_research_package"]
