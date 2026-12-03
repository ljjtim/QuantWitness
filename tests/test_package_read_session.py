"""同次包读取复用仍保留诊断、加载与消费者隔离。"""
from pathlib import Path
import shutil

import pytest
import yaml

from research_pipeline.packages import load_research_package, read_package_documents
from research_pipeline.packages.lint import diagnose_research_package, validate_lint_declarations
from research_pipeline.packages.models import ResearchPackageError
from research_pipeline.packages.store import PACKAGE_FILES


@pytest.fixture
def package_root(tmp_path):
    root = tmp_path / "package"
    source = Path(__file__).resolve().parents[1] / "examples/equity_cross_section/package"
    for name in PACKAGE_FILES:
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / name, target)
    return root


def test_one_read_serves_diagnostics_and_repeated_loads(package_root, monkeypatch):
    expected = load_research_package(package_root)
    expected_issues = diagnose_research_package(package_root)
    original = yaml.load
    calls = []

    def counted(text, **kwargs):
        calls.append(text)
        return original(text, **kwargs)

    monkeypatch.setattr(yaml, "load", counted)
    documents = read_package_documents(package_root)
    assert diagnose_research_package(package_root, documents=documents) == expected_issues
    validate_lint_declarations(package_root, documents=documents)
    for _ in range(3):
        assert load_research_package(package_root, documents=documents) == expected
    assert len(calls) == len(PACKAGE_FILES)


def test_next_read_observes_changed_declaration(package_root):
    documents = read_package_documents(package_root)
    original = load_research_package(package_root, documents=documents)
    path = package_root / "package.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload["display_name"] = "新的显示名称"
    path.write_text(yaml.safe_dump(payload, allow_unicode=True), encoding="utf-8")
    assert load_research_package(package_root, documents=documents) == original
    fresh = load_research_package(package_root, documents=read_package_documents(package_root))
    assert fresh.display_name == "新的显示名称"
    assert fresh.package_hash != original.package_hash


def test_all_parse_errors_still_aggregate(package_root):
    for name in ("package.yaml", "spec/research.yaml"):
        (package_root / name).write_text("broken: [", encoding="utf-8")
    expected = diagnose_research_package(package_root)
    documents = read_package_documents(package_root)
    assert diagnose_research_package(package_root, documents=documents) == expected
    assert {issue["file"] for issue in expected} == {"package.yaml", "spec/research.yaml"}
    with pytest.raises(ResearchPackageError, match="无法读取 package.yaml"):
        load_research_package(package_root, documents=documents)


def test_load_rechecks_layout_after_read(package_root):
    documents = read_package_documents(package_root)
    (package_root / "runner.py").write_text("pass\n", encoding="utf-8")
    with pytest.raises(ResearchPackageError, match="只允许四个声明文件"):
        load_research_package(package_root, documents=documents)


def test_consumer_payload_cannot_change_next_load(package_root):
    documents = read_package_documents(package_root)
    first = load_research_package(package_root, documents=documents)
    payload = first.payload()
    payload["display_name"] = "其他消费者"
    payload["spec_payload"]["requests"] = []
    with pytest.raises(TypeError):
        first.spec_payload["requests"][0]["request_id"] = "changed"
    assert load_research_package(package_root, documents=documents) == first


def test_read_session_rejects_another_package_root(package_root, tmp_path):
    documents = read_package_documents(package_root)
    with pytest.raises(ResearchPackageError, match="目录不一致"):
        load_research_package(tmp_path / "other", documents=documents)


def test_native_safe_parser_preserves_package_and_rejects_python_tags(package_root, monkeypatch):
    native_loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    native = load_research_package(package_root)
    monkeypatch.setattr(yaml, "CSafeLoader", yaml.SafeLoader, raising=False)
    assert load_research_package(package_root) == native
    for loader in {yaml.SafeLoader, native_loader}:
        with pytest.raises(yaml.YAMLError):
            yaml.load("!!python/object:builtins.object {}", Loader=loader)
