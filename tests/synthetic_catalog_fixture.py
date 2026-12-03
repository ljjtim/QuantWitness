"""供公开单元测试复用的轻量合成 Catalog 声明与编译锁。"""

from __future__ import annotations

import atexit
from functools import lru_cache
from pathlib import Path
import shutil
import tempfile

from research_pipeline.catalog import CompiledCatalog, DeclarativeCatalog, compile_catalog, load_declarative_catalog


FIXTURE_YAML = Path(__file__).resolve().parent / "fixtures" / "synthetic_catalog.yaml"


@lru_cache(maxsize=1)
def load_synthetic_declarative_catalog() -> DeclarativeCatalog:
    """加载不含本机私有表与私有审批的通用合成 Catalog 声明。"""

    return load_declarative_catalog((FIXTURE_YAML,), allow_generated_approvals=True)


@lru_cache(maxsize=1)
def synthetic_catalog_lock_root() -> Path:
    """进程内编译一次临时合成 Catalog Lock，退出时自动清理。"""

    temp_root = Path(tempfile.mkdtemp(prefix="qw-synthetic-catalog-"))
    atexit.register(shutil.rmtree, temp_root, True)
    lock_root = temp_root / "catalog-lock"
    compile_synthetic_catalog(lock_root)
    return lock_root


def compile_synthetic_catalog(release_root: Path) -> CompiledCatalog:
    source = load_synthetic_declarative_catalog()
    return compile_catalog(
        baseline=source.baseline,
        expected_baseline_hash=source.baseline.content_hash,
        manifest=source.manifest,
        contracts=source.contracts,
        decisions=source.decisions,
        release_root=release_root,
    )


def load_synthetic_compiled_catalog() -> CompiledCatalog:
    return CompiledCatalog.load(synthetic_catalog_lock_root())
