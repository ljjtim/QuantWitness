from __future__ import annotations

import inspect
import importlib.util
from pathlib import Path

import pytest

if importlib.util.find_spec("factor_calc") is None:
    pytest.skip("缺少 monorepo factor_calc，跳过集成边界测试", allow_module_level=True)

from factor_calc.db_writer import FactorWriter
from factor_calc.publisher import FactorPublisher
from factor_calc.publisher import FactorReadLease as PublisherReadLease
from factor_contracts import FactorReadLease as SharedReadLease

pytestmark = pytest.mark.external_factor


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
RESEARCH_PACKAGE = REPOSITORY_ROOT / "research_pipeline" / "src" / "research_pipeline"


def test_research_pipeline_does_not_import_factor_publisher():
    for path in RESEARCH_PACKAGE.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "factor_calc.publisher" not in text, f"{path} 不得导入写入侧 Publisher"
        assert "FactorPublisher" not in text, f"{path} 不得持有写入侧 Publisher"


def test_factor_publisher_reexports_the_shared_lock_implementation():
    assert PublisherReadLease is SharedReadLease


def test_factor_publisher_has_only_controlled_write_entrypoints():
    public_methods = {
        name
        for name, value in inspect.getmembers(FactorPublisher, inspect.isfunction)
        if not name.startswith("_")
    }

    assert public_methods == {
        "initialize_empty_database",
        "inspect_schema",
        "migrate_legacy_database",
        "publish_recomputed_database",
        "publish_risk_database",
        "validate_schema",
    }


def test_legacy_factor_writer_refuses_official_factor_database_path(tmp_path):
    database_path = tmp_path / "data_factor.duckdb"

    with pytest.raises(ValueError, match="FactorPublisher"):
        FactorWriter(database_path)

    assert not database_path.exists()


def test_readmes_state_factor_database_authorization_and_readonly_boundary():
    factor_readme = (REPOSITORY_ROOT / "factor_calc" / "README.md").read_text(
        encoding="utf-8"
    )
    research_readme = (REPOSITORY_ROOT / "research_pipeline" / "README.md").read_text(
        encoding="utf-8"
    )

    assert "FactorPublisher" in factor_readme
    assert "真实 `data_factor.duckdb`" in factor_readme
    assert "单独授权" in factor_readme
    assert "共享读租约" in factor_readme
    assert "独占发布窗口" in factor_readme
    assert "`data_factor.duckdb` 默认只读" in research_readme
    assert "不导入 `FactorPublisher`" in research_readme


def test_current_research_docs_do_not_claim_factor_publish_ownership():
    research_readme = (
        REPOSITORY_ROOT / "research_pipeline" / "README.md"
    ).read_text(encoding="utf-8")

    assert "`data_factor.duckdb` 默认只读" in research_readme
    assert "研究主链不导入 `FactorPublisher`" in research_readme
    assert "因子发布必须走独立授权流程" in research_readme
