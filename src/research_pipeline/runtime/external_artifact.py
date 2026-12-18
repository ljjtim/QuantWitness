"""大型目录工件的同盘 staging、内容校验与原子提交。"""

from __future__ import annotations

from research_pipeline.platform.stage_timing import timed
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import shutil
from types import MappingProxyType
from typing import Callable, Mapping
import uuid

from research_pipeline.platform.atomic_directory import publish_directory
from research_pipeline.platform.audit_mode import strict_audit_enabled
from research_pipeline.platform.immutable_files import remove_tree
from research_pipeline.platform.validation import file_sha256
from research_pipeline.data_plane.path_policy import PathRolePolicy
from research_pipeline.data_plane.errors import DataPlaneError
from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification,
)
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.platform.causal_time import (
    CORE_FEATURE_TIME_COLUMNS,
    CORE_LABEL_TIME_COLUMNS,
    attach_core_time_facts_arrow,
    daily_time_keys,
)

from .contracts import ArtifactRef
from .errors import RuntimeIntegrityError

_staging_files = ContextVar("staging_files", default=None)


@contextmanager
def core_parquet_handoff(root):
    """仅核心写者和紧接着的提交共享本次真实文件验收。"""
    token = _staging_files.set((Path(root).resolve(), {}))
    try:
        yield
    finally:
        _staging_files.reset(token)


@timed("verify")
def parquet_descriptor(path, *, produced=False):
    import pyarrow as pa
    import pyarrow.parquet as pq

    try:
        digest = file_sha256(path)
        footer = pq.read_metadata(path)
        schema = typed_canonical_hash({"schema": str(footer.schema.to_arrow_schema())})
    except (OSError, pa.ArrowException) as exc:
        raise RuntimeIntegrityError(f"ExternalArtifactCommit Parquet 无法读取: {path.name}") from exc
    result = dict(path=path.name, sha256=digest, schema_hash=schema, row_count=footer.num_rows)
    scope = _staging_files.get()
    if produced and scope and path.resolve().is_relative_to(scope[0]):
        scope[1][path.resolve()] = (path.stat(), result.copy())
    return result


EXTERNAL_ARTIFACT_COMMIT_VERSION = "research-external-artifact-commit-v2"

_FORMAL_CAUSAL_ARTIFACT_COLUMNS = {
    "research.feature-set.v1": frozenset(CORE_FEATURE_TIME_COLUMNS),
    "research.label.v1": frozenset(CORE_LABEL_TIME_COLUMNS),
}
_CAUSAL_LINEAGE_METADATA_KEY = b"research_pipeline_causal_lineage"
_CAUSAL_DATE_CONTRACT_METADATA_KEY = b"research_pipeline_causal_date_contract"
_CAUSAL_DATE_CONTRACT_VERSION = b"project-causal-dates-v1"


def _require_commit_token(value: str) -> None:
    if (
        len(value) != 32
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise RuntimeIntegrityError("ExternalArtifactCommit commit_token 无效")




def _digest_mapping(value: Mapping[str, str], field: str, *, allow_empty: bool = False) -> Mapping[str, str]:
    if not isinstance(value, Mapping) or (not allow_empty and not value):
        raise RuntimeIntegrityError(f"ExternalArtifactCommit {field} 无效")
    normalized = {}
    for key, digest in value.items():
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(digest, str)
            or len(digest) != 64
            or any(character not in "0123456789abcdef" for character in digest)
        ):
            raise RuntimeIntegrityError(f"ExternalArtifactCommit {field} 含无效条目")
        normalized[key] = digest
    return MappingProxyType(dict(sorted(normalized.items())))


@dataclass(frozen=True)
class ExternalArtifactCommit:
    artifact_name: str
    artifact_type: str
    commit_token: str
    files: Mapping[str, str]
    schema_hashes: Mapping[str, str]
    row_counts: Mapping[str, int]
    semantic_hash: str
    manifest_hash: str
    contract_version: str = EXTERNAL_ARTIFACT_COMMIT_VERSION

    def __post_init__(self) -> None:
        if not self.artifact_name or not self.artifact_type or not self.commit_token:
            raise RuntimeIntegrityError("ExternalArtifactCommit 身份字段不完整")
        _require_commit_token(self.commit_token)
        if self.contract_version != EXTERNAL_ARTIFACT_COMMIT_VERSION:
            raise RuntimeIntegrityError("ExternalArtifactCommit 版本不受支持")
        object.__setattr__(self, "files", _digest_mapping(self.files, "files"))
        object.__setattr__(
            self,
            "schema_hashes",
            _digest_mapping(self.schema_hashes, "schema_hashes", allow_empty=True),
        )
        rows = {
            key: value
            for key, value in self.row_counts.items()
            if isinstance(key, str) and key and type(value) is int and value >= 0
        }
        if len(rows) != len(self.row_counts) or set(rows) != set(self.schema_hashes):
            raise RuntimeIntegrityError("ExternalArtifactCommit row_count/schema 不闭合")
        object.__setattr__(self, "row_counts", MappingProxyType(dict(sorted(rows.items()))))
        if self.semantic_hash != typed_canonical_hash(self.semantic_payload()):
            raise RuntimeIntegrityError("ExternalArtifactCommit semantic hash 不一致")
        if self.manifest_hash != typed_canonical_hash(self.identity_payload()):
            raise RuntimeIntegrityError("ExternalArtifactCommit manifest hash 不一致")

    def semantic_payload(self) -> dict[str, object]:
        return {
            "artifact_name": self.artifact_name,
            "artifact_type": self.artifact_type,
            "files": dict(self.files),
            "schema_hashes": dict(self.schema_hashes),
            "row_counts": dict(self.row_counts),
            "contract_version": self.contract_version,
        }

    def payload(self) -> dict[str, object]:
        return {
            **self.semantic_payload(),
            "commit_token": self.commit_token,
            "semantic_hash": self.semantic_hash,
        }

    def identity_payload(self) -> dict[str, object]:
        """返回稳定内容身份；随机发布事务令牌不参与下游缓存身份。"""

        return {
            **self.semantic_payload(),
            "semantic_hash": self.semantic_hash,
        }

    def to_dict(self) -> dict[str, object]:
        return {**self.payload(), "manifest_hash": self.manifest_hash}

    @property
    def artifact_ref(self) -> ArtifactRef:
        return ArtifactRef(
            self.artifact_name,
            self.artifact_type,
            self.semantic_hash,
            self.manifest_hash,
        )

    @classmethod
    def build(
        cls,
        *,
        artifact_name: str,
        artifact_type: str,
        commit_token: str,
        files: Mapping[str, str],
        schema_hashes: Mapping[str, str],
        row_counts: Mapping[str, int],
    ) -> "ExternalArtifactCommit":
        semantic = {
            "artifact_name": artifact_name,
            "artifact_type": artifact_type,
            "files": dict(sorted(files.items())),
            "schema_hashes": dict(sorted(schema_hashes.items())),
            "row_counts": dict(sorted(row_counts.items())),
            "contract_version": EXTERNAL_ARTIFACT_COMMIT_VERSION,
        }
        semantic_hash = typed_canonical_hash(semantic)
        identity = {**semantic, "semantic_hash": semantic_hash}
        return cls(
            artifact_name,
            artifact_type,
            commit_token,
            files,
            schema_hashes,
            row_counts,
            semantic_hash,
            typed_canonical_hash(identity),
        )

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "ExternalArtifactCommit":
        expected = {
            "artifact_name", "artifact_type", "commit_token", "files", "schema_hashes",
            "row_counts", "semantic_hash", "manifest_hash", "contract_version",
        }
        if not isinstance(payload, Mapping) or set(payload) != expected:
            raise RuntimeIntegrityError("ExternalArtifactCommit schema 无效")
        mappings = tuple(payload[field] for field in ("files", "schema_hashes", "row_counts"))
        if any(not isinstance(item, Mapping) for item in mappings):
            raise RuntimeIntegrityError("ExternalArtifactCommit 映射字段无效")
        if any(not isinstance(payload[field], str) for field in expected - {"files", "schema_hashes", "row_counts"}):
            raise RuntimeIntegrityError("ExternalArtifactCommit 文本字段无效")
        return cls(
            str(payload["artifact_name"]),
            str(payload["artifact_type"]),
            str(payload["commit_token"]),
            dict(payload["files"]),  # type: ignore[arg-type]
            dict(payload["schema_hashes"]),  # type: ignore[arg-type]
            dict(payload["row_counts"]),  # type: ignore[arg-type]
            str(payload["semantic_hash"]),
            str(payload["manifest_hash"]),
            str(payload["contract_version"]),
        )


class ExternalArtifactStore:
    def __init__(
        self,
        root: str | Path,
        *,
        create: bool = True,
        verification_session: RunScopedArtifactVerification | None = None,
    ) -> None:
        self.root = Path(root).resolve()
        self.verification_session = verification_session
        self.staging_root = self.root / ".staging"
        self.objects_root = self.root / "objects"
        if create:
            self.staging_root.mkdir(parents=True, exist_ok=True)
            self.objects_root.mkdir(parents=True, exist_ok=True)
        elif not (
            self.root.is_dir()
            and self.staging_root.is_dir()
            and self.objects_root.is_dir()
        ):
            raise RuntimeIntegrityError("ExternalArtifactStore 只读打开时目录不存在")

    def prepare(self) -> Path:
        token = uuid.uuid4().hex
        staging = self.staging_root / token
        staging.mkdir(exist_ok=False)
        from .artifact_lifecycle import external_staging_started

        external_staging_started(staging)
        return staging

    @timed("commit")
    def import_verified(
        self,
        source_store: "ExternalArtifactStore",
        commit: ExternalArtifactCommit,
    ) -> ExternalArtifactCommit:
        """消费本次源验证后复制；目标重新验收，保持稳定 ArtifactRef。"""
        verified = source_store.verify(commit.semantic_hash)
        if verified != commit:
            raise RuntimeIntegrityError("待导入 external artifact 引用漂移")
        staging = self.staging_root / commit.commit_token
        if staging.exists():
            raise RuntimeIntegrityError("child external artifact staging token 冲突")
        staging.mkdir()
        source_root = source_store.objects_root / commit.semantic_hash
        try:
            for relative_path in commit.files:
                source = source_root / relative_path
                target = staging / relative_path
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
            imported = self.commit(
                staging,
                artifact_name=commit.artifact_name,
                artifact_type=commit.artifact_type,
            )
        except Exception:
            remove_tree(staging, ignore_errors=True)
            raise
        if imported != commit:
            raise RuntimeIntegrityError("child external artifact 导入后身份漂移")
        return imported

    @timed("commit")
    def commit(
        self,
        staging_root: str | Path,
        *,
        artifact_name: str,
        artifact_type: str,
        producer_scope: str = "core",
        core_time_facts: object | None = None,
        causal_time_key_columns: tuple[str, ...] = (),
        causal_lineage: object | None = None,
        phase_hook: Callable[[str], None] | None = None,
    ) -> ExternalArtifactCommit:
        staging = Path(staging_root).resolve()
        if staging.parent != self.staging_root or not staging.is_dir():
            raise RuntimeIntegrityError("ExternalArtifactCommit staging 路径越界")
        from .artifact_lifecycle import external_staging_finished

        try:
            if producer_scope not in {"core", "project"}:
                raise RuntimeIntegrityError("ExternalArtifactCommit producer_scope 无效")
            payload_paths = self._materialize_staging_links(staging)
            if payload_paths is None:
                payload_paths = tuple(self._iter_payload_paths(staging, exclude_root_control_files=True))
            if producer_scope == "project":
                self._apply_project_causal_time_boundary(
                    payload_paths,
                    artifact_type,
                    core_time_facts=core_time_facts,
                    key_columns=causal_time_key_columns,
                    causal_lineage=causal_lineage,
                )
            elif core_time_facts is not None or causal_time_key_columns or causal_lineage is not None:
                raise RuntimeIntegrityError("只有项目扩展提交可以附加核心时间上下文")
            files, schema_hashes, row_counts = self._inspect(
                staging, exclude_root_control_files=True, payload_paths=payload_paths,
            )
            manifest = ExternalArtifactCommit.build(
                artifact_name=artifact_name,
                artifact_type=artifact_type,
                commit_token=staging.name,
                files=files,
                schema_hashes=schema_hashes,
                row_counts=row_counts,
            )
            (staging / "manifest.json").write_text(canonical_json(manifest.to_dict()), encoding="utf-8")
            if phase_hook:
                phase_hook("manifest_written")
            (staging / "COMMITTED").write_text(manifest.manifest_hash, encoding="ascii")
            if phase_hook:
                phase_hook("before_commit")
            target = self.objects_root / manifest.semantic_hash
            try:
                if target.exists():
                    raise FileExistsError(target)
                publish_directory(staging, target)
            except OSError:
                if not target.is_dir():
                    raise
                existing = self.verify(manifest.semantic_hash)
                remove_tree(staging, ignore_errors=True)
                if existing.semantic_payload() != manifest.semantic_payload():
                    raise RuntimeIntegrityError("同 external artifact key 出现冲突内容")
                return existing
            if strict_audit_enabled():
                manifest = self._verify_uncached(target, manifest.semantic_hash)
            if self.verification_session is None:
                return manifest
            return self.verification_session.remember(
                "external_artifact",
                str(target),
                manifest,
            )
        finally:
            external_staging_finished(staging)


    @staticmethod
    def _materialize_staging_links(staging: Path) -> tuple[tuple[str, Path], ...] | None:
        """收集待验收文件，发布前实体化会随目录移动断开的链接。"""
        links: list[Path] = []
        files: list[tuple[str, Path]] = []
        policy = PathRolePolicy()
        for directory, directories, filenames in policy._walk_resolved(staging):
            parent = Path(directory)
            filename_set = set(filenames)
            for name in (*directories, *filenames):
                path = parent / name
                resolved = policy._resolve_contained_path(
                    root=staging, candidate=path, root_role="external_staging",
                    path_role="external_staging_item", expected_kind="any",
                )
                if resolved != path and not any(link in path.parents for link in links):
                    links.append(path)
                if name in filename_set and not (parent == staging and name in {"manifest.json", "COMMITTED"}):
                    files.append((path.relative_to(staging).as_posix(), resolved))
        for path in links:
            temporary = staging.parent / f".linked-content-{uuid.uuid4().hex}"
            try:
                if path.is_dir():
                    shutil.copytree(path.resolve(), temporary, symlinks=False)
                    if path.is_symlink():
                        path.unlink()
                    else:
                        # Windows junction 本身是目录项；rmdir 不递归删除其目标。
                        path.rmdir()
                else:
                    shutil.copyfile(path.resolve(), temporary)
                    path.unlink()
                os.replace(temporary, path)
            finally:
                if temporary.is_dir():
                    shutil.rmtree(temporary)
                elif temporary.exists():
                    temporary.unlink()
        # 实体化后用新的真实路径重新枚举少数带目录链接的工件。
        return None if links else tuple(files)

    @staticmethod
    @timed("attach")
    def _apply_project_causal_time_boundary(
        payload_paths: tuple[tuple[str, Path], ...],
        artifact_type: str,
        *,
        core_time_facts: object | None,
        key_columns: tuple[str, ...],
        causal_lineage: object | None,
    ) -> None:
        protected = _FORMAL_CAUSAL_ARTIFACT_COLUMNS.get(artifact_type)
        if protected is None:
            if core_time_facts is not None or key_columns or causal_lineage is not None:
                raise RuntimeIntegrityError("非 Feature/Label 项目工件不能附加因果时间上下文")
            return
        import pyarrow as pa
        import pyarrow.parquet as pq

        parquet_paths = [path for _, path in payload_paths if path.suffix == ".parquet"]
        if len(parquet_paths) != 1:
            raise RuntimeIntegrityError("项目正式 Feature/Label 每次提交必须恰好一个 Parquet")
        path = parquet_paths[0]
        try:
            original = pq.read_table(path)
            self_reported = sorted(set(original.column_names).intersection(protected))
            if self_reported:
                raise RuntimeIntegrityError(
                    f"项目扩展不得提交核心时间事实: {self_reported}"
                )
            if core_time_facts is None:
                raise RuntimeIntegrityError(
                    "项目扩展缺少核心伴随时间上下文，不能直接提交正式 Feature/Label"
                )
            if not isinstance(core_time_facts, pa.Table) or not key_columns:
                raise RuntimeIntegrityError("项目扩展核心时间上下文无效")
            metadata = dict(original.schema.metadata or {})
            if _CAUSAL_LINEAGE_METADATA_KEY in metadata:
                raise RuntimeIntegrityError("项目扩展不得提交核心来源 lineage")
            table = attach_core_time_facts_arrow(
                original,
                core_time_facts,
                key_columns=key_columns,
                is_feature=artifact_type == "research.feature-set.v1",
            )
            if causal_lineage is not None:
                if not isinstance(causal_lineage, (list, tuple)) or not causal_lineage:
                    raise RuntimeIntegrityError("项目扩展核心来源 lineage 无效")
                metadata[_CAUSAL_LINEAGE_METADATA_KEY] = canonical_json(
                    list(causal_lineage)
                ).encode("utf-8")
            daily_keys = daily_time_keys(artifact_type == "research.feature-set.v1")
            if set(key_columns) == set(daily_keys) and pa.types.is_date(table["observation_session"].type):
                # 日频工件按 UTC 封存，保留时间单位与字段元数据，最终汇集只复制分区。
                for name in ("observation_time", "available_time", "label_start_time", "label_end_time"):
                    if name not in table.column_names:
                        continue
                    position = table.schema.get_field_index(name)
                    field = table.schema.field(position)
                    if pa.types.is_timestamp(field.type) and field.type.tz == "UTC":
                        continue
                    unit = field.type.unit if pa.types.is_timestamp(field.type) else "ns"
                    dtype = pa.timestamp(unit, tz="UTC")
                    table = table.set_column(position, field.with_type(dtype), table[name].cast(dtype))
                    metadata.pop(b"pandas", None)
            if causal_lineage and any(fact.get("daily_time") is not None for fact in causal_lineage):
                index = table.schema.get_field_index("decision_time")
                field = table.schema.field(index).with_metadata({
                    _CAUSAL_DATE_CONTRACT_METADATA_KEY: _CAUSAL_DATE_CONTRACT_VERSION,
                })
                table = table.set_column(index, field, table.column(index))
            pq.write_table(table.replace_schema_metadata(metadata), path)
        except RuntimeIntegrityError:
            raise
        except Exception as exc:
            raise RuntimeIntegrityError("项目扩展核心时间上下文合并失败") from exc

    @timed("verify")
    def verify(self, artifact_key: str) -> ExternalArtifactCommit:
        target = (self.objects_root / artifact_key).resolve()
        if self.verification_session is None:
            return self._verify_uncached(target, artifact_key)
        return self.verification_session.resolve(
            "external_artifact",
            str(target),
            lambda: self._verify_uncached(target, artifact_key),
        )

    def _verify_uncached(
        self,
        target: Path,
        artifact_key: str,
    ) -> ExternalArtifactCommit:
        manifest = self._read_commit(target, artifact_key)
        files, schemas, rows = self._inspect(target, exclude_root_control_files=True)
        if files != manifest.files or schemas != manifest.schema_hashes or rows != manifest.row_counts:
            raise RuntimeIntegrityError("ExternalArtifactCommit 文件、schema 或行数漂移")
        return manifest

    def _read_commit(self, target: Path, artifact_key: str) -> ExternalArtifactCommit:
        return self.read_manifest(self.objects_root, target, artifact_key)

    @staticmethod
    def read_manifest(objects_root: Path, target: Path, artifact_key: str) -> ExternalArtifactCommit:
        """只读提交控制文件，载荷由实际消费者核验。"""
        if (not isinstance(artifact_key, str) or len(artifact_key) != 64
                or any(character not in "0123456789abcdef" for character in artifact_key)
                or target.parent != objects_root or not target.is_dir()):
            raise RuntimeIntegrityError("ExternalArtifactCommit 对象路径越界或不存在")
        try:
            manifest_path, marker_path = PathRolePolicy().resolve_manifest_files(
                allowed_root=target, relative_paths=("manifest.json", "COMMITTED"),
                root_role="external_artifact", file_role="external_artifact_control",
            )
            payload = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest = ExternalArtifactCommit.from_dict(payload)
            marker = marker_path.read_text(encoding="ascii")
        except (DataPlaneError, OSError, UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
            raise RuntimeIntegrityError("ExternalArtifactCommit manifest 无法读取") from exc
        if manifest.semantic_hash != artifact_key or marker != manifest.manifest_hash:
            raise RuntimeIntegrityError("ExternalArtifactCommit 身份或 marker 漂移")
        return manifest

    def read_committed_json(self, reference: ArtifactRef, relative_path: str) -> object:
        """核对已提交引用和所需 JSON 成员，其他成员由实际消费者验收。"""
        target = (self.objects_root / reference.artifact_key).resolve()
        manifest = self._read_commit(target, reference.artifact_key)
        if manifest.artifact_ref != reference or relative_path not in manifest.files:
            raise RuntimeIntegrityError("ExternalArtifactCommit 引用或所需 JSON 文件不一致")
        try:
            path, = PathRolePolicy().resolve_manifest_files(
                allowed_root=target, relative_paths=(relative_path,), root_role="external_artifact",
                file_role="external_artifact_payload",
            )
            content = path.read_bytes()
            if hashlib.sha256(content).hexdigest() != manifest.files[relative_path]:
                raise RuntimeIntegrityError("ExternalArtifactCommit 所需 JSON 文件内容漂移")
            return json.loads(content)
        except (DataPlaneError, OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeIntegrityError("ExternalArtifactCommit 所需 JSON 文件无法读取") from exc

    def verify_snapshot(
        self,
        commit: ExternalArtifactCommit,
        source_root: str | Path,
        *,
        prefix: str,
    ) -> None:
        """证明领域函数实际读取的目录与 Runtime 输入引用逐字一致。"""
        if not prefix or "/" in prefix or "\\" in prefix or prefix in {".", ".."}:
            raise RuntimeIntegrityError("ExternalArtifactCommit snapshot prefix 无效")
        verified = self.verify(commit.semantic_hash)
        if verified != commit:
            raise RuntimeIntegrityError("ExternalArtifactCommit snapshot 引用漂移")
        if self.verification_session is not None:
            expected_root = self.objects_root / commit.semantic_hash / prefix
            try:
                source = Path(source_root).resolve(strict=True)
                expected = expected_root.resolve(strict=True)
            except OSError as exc:
                raise RuntimeIntegrityError(
                    "Runtime 实际输入目录与 ExternalArtifactCommit 不一致"
                ) from exc
            expected_files = tuple(
                key for key in commit.files if key.startswith(f"{prefix}/")
            )
            if source != expected or not expected_files:
                raise RuntimeIntegrityError(
                    "Runtime 实际输入目录与 ExternalArtifactCommit 不一致"
                )
            return
        files, schemas, rows = self._inspect(
            Path(source_root).resolve(),
            exclude_root_control_files=False,
        )
        prefixed_files = {f"{prefix}/{key}": value for key, value in files.items()}
        prefixed_schemas = {f"{prefix}/{key}": value for key, value in schemas.items()}
        prefixed_rows = {f"{prefix}/{key}": value for key, value in rows.items()}
        expected_files = {
            key: value for key, value in commit.files.items() if key.startswith(f"{prefix}/")
        }
        expected_schemas = {
            key: value for key, value in commit.schema_hashes.items() if key.startswith(f"{prefix}/")
        }
        expected_rows = {
            key: value for key, value in commit.row_counts.items() if key.startswith(f"{prefix}/")
        }
        if (
            prefixed_files != expected_files
            or prefixed_schemas != expected_schemas
            or prefixed_rows != expected_rows
        ):
            raise RuntimeIntegrityError("Runtime 实际输入目录与 ExternalArtifactCommit 不一致")

    @staticmethod
    def _inspect(
        root: Path,
        *,
        exclude_root_control_files: bool,
        payload_paths: tuple[tuple[str, Path], ...] | None = None,
    ) -> tuple[dict[str, str], dict[str, str], dict[str, int]]:
        scope = _staging_files.get()
        proofs = scope[1] if scope and root.resolve() == scope[0] and not strict_audit_enabled() else {}

        paths = payload_paths
        if paths is None:
            paths = ExternalArtifactStore._iter_payload_paths(
                root, exclude_root_control_files=exclude_root_control_files,
            )
        files: dict[str, str] = {}
        schemas: dict[str, str] = {}
        rows: dict[str, int] = {}
        for relative, path in paths:
            if path.suffix.lower() != ".parquet":
                files[relative] = file_sha256(path)
                continue
            proof = proofs.pop(path.resolve(), None) if proofs else None
            item = proof[1] if proof and proof[0] == path.stat() else parquet_descriptor(path)
            files[relative] = item["sha256"]
            schemas[relative] = item["schema_hash"]
            rows[relative] = item["row_count"]
        if not files:
            raise RuntimeIntegrityError("ExternalArtifactCommit 不能提交空目录")
        return dict(sorted(files.items())), dict(sorted(schemas.items())), dict(sorted(rows.items()))

    @staticmethod
    def _iter_payload_paths(root: Path, *, exclude_root_control_files: bool):
        policy = PathRolePolicy()
        resolved_root = policy.resolve_root(root, role="external_artifact_root")
        for directory, dirnames, filenames in policy._walk_resolved(resolved_root):
            directory_path = Path(directory)
            for name in sorted(filenames):
                if (
                    exclude_root_control_files
                    and directory_path == resolved_root
                    and name in {"manifest.json", "COMMITTED"}
                ):
                    continue
                path = policy._resolve_contained_path(
                    root=resolved_root,
                    candidate=directory_path / name,
                    root_role="external_artifact_root",
                    path_role="external_artifact_file",
                    expected_kind="file",
                )
                relative = (directory_path / name).relative_to(resolved_root).as_posix()
                yield relative, path


__all__ = [
    "EXTERNAL_ARTIFACT_COMMIT_VERSION",
    "ExternalArtifactCommit",
    "ExternalArtifactStore",
]
