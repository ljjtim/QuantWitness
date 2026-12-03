from __future__ import annotations

from pathlib import Path
import inspect
import importlib.util

import pytest

if importlib.util.find_spec("factor_calc") is None:
    pytest.skip("缺少 monorepo factor_calc，跳过集成边界测试", allow_module_level=True)

import factor_calc.publisher as publisher_package
from factor_calc.publisher.migration import (
    _prepare_legacy_migration_staging,
    execute_legacy_migration,
)

pytestmark = pytest.mark.external_factor


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def test_research_side_cannot_import_legacy_migration_write_function():
    assert not hasattr(publisher_package, "execute_legacy_migration")
    assert not hasattr(publisher_package, "build_legacy_migration_plan")


def test_factor_publisher_exposes_no_generic_sql_write_hook():
    forbidden = {
        "execute",
        "execute_sql",
        "run_sql",
        "write",
        "write_callback",
    }
    assert forbidden.isdisjoint(dir(publisher_package.FactorPublisher))


def test_publish_transaction_reads_only_parquet_staging():
    publish_source = inspect.getsource(execute_legacy_migration)
    prepare_source = inspect.getsource(_prepare_legacy_migration_staging)

    assert "ATTACH" not in publish_source
    assert "FactorReadLease" in prepare_source
    assert "COPY" in prepare_source
    assert "_load_and_validate_staging" in publish_source


def test_current_docs_keep_factor_migration_outside_research_mainline():
    factor_readme = (
        REPOSITORY_ROOT / "factor_calc" / "README.md"
    ).read_text(encoding="utf-8")
    compact_factor_readme = "".join(factor_readme.split())

    assert "停止继续抽取主库旧因子表" in factor_readme
    assert "不包含删除旧因子表" in compact_factor_readme
    catalog = (REPOSITORY_ROOT / "research_pipeline" / "docs" / "catalog-and-inputs.md").read_text(encoding="utf-8")
    assert "因子发布和研究读取相互隔离" in catalog
    assert "框架不计算或发布具体因子" in catalog
