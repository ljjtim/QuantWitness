import json
import shutil
import sys
from pathlib import Path

import pytest
import yaml

from observation_package_support import copy_observation_package
from research_pipeline.cli import main
from research_pipeline.packages import ResearchPackageError, load_research_package
from research_pipeline.packages.store import PACKAGE_FILES, SINGLE_PACKAGE_FILE, validate_research_package_layout
from research_pipeline.packages.variants import VARIANT_SET_VERSION, expand_research_package_variants


def _write_single(split, destination):
    metadata, sources, localization, spec = [
        yaml.safe_load((split / name).read_text(encoding="utf-8")) for name in PACKAGE_FILES
    ]
    destination.mkdir(exist_ok=True)
    path = destination / SINGLE_PACKAGE_FILE
    path.write_text(yaml.safe_dump(dict(package=metadata, sources=sources["sources"],
                                        localization=localization["decisions"], spec=spec),
                                   allow_unicode=True, sort_keys=False), encoding="utf-8")
    return path


@pytest.fixture
def layouts(tmp_path):
    example = Path(__file__).resolve().parents[1] / "examples/equity_cross_section/package"
    split = tmp_path / "split"
    shutil.copytree(example, split)
    single = _write_single(split, tmp_path / "single")
    return split, single


def test_single_package_hash_matches_split_and_reads_once(layouts, monkeypatch):
    from research_pipeline.packages.store import read_package_documents

    split, single = layouts
    expected = load_research_package(split)
    load_yaml = yaml.load
    calls = []

    def counted(text, **kwargs):
        calls.append(text)
        return load_yaml(text, **kwargs)

    monkeypatch.setattr(yaml, "load", counted)
    documents = read_package_documents(single.parent)
    actual = load_research_package(single.parent, documents=documents)
    assert actual.package_hash == expected.package_hash
    assert actual.payload() == expected.payload()
    assert len(calls) == 1


@pytest.mark.parametrize(("mutation", "message"), [
    ("missing", "字段不完整"), ("unknown", "未知字段"), ("wrong_type", "sources 必须是列表"),
    ("mixed", "不能同时存在"), ("extra_file", "只允许research_package.yaml"),
    ("link", "不允许符号链接"), ("junction", "不允许符号链接"),
])
def test_single_package_rejects_invalid_layout(layouts, tmp_path, mutation, message):
    split, single = layouts
    if mutation in {"missing", "unknown", "wrong_type"}:
        payload = yaml.safe_load(single.read_text(encoding="utf-8"))
        if mutation == "missing":
            del payload["spec"]
        elif mutation == "unknown":
            payload["unknown"] = {}
        else:
            payload["sources"] = {}
        single.write_text(yaml.safe_dump(payload), encoding="utf-8")
    elif mutation == "mixed":
        shutil.copyfile(split / "package.yaml", single.parent / "package.yaml")
    elif mutation == "extra_file":
        (single.parent / "other.yaml").write_text("{}", encoding="utf-8")
    elif mutation == "link":
        outside = tmp_path / "outside.yaml"
        single.rename(outside)
        try:
            single.symlink_to(outside)
        except OSError as exc:
            pytest.skip(f"环境不能创建符号链接：{exc}")
    else:
        if sys.platform != "win32":
            pytest.skip("junction 只适用于 Windows")
        from _winapi import CreateJunction

        CreateJunction(str(split), str(single.parent / "minute-scopes"))
    with pytest.raises(ResearchPackageError, match=message):
        load_research_package(single.parent)


def test_single_package_init_and_workspace_parameter_override(layouts, tmp_path, capsys):
    _, single = layouts
    draft = tmp_path / "draft"
    assert main(["package", "init", str(draft), "--single-file", "--json"]) == 0
    capsys.readouterr()
    validate_research_package_layout(draft)
    assert {path.name for path in draft.iterdir()} == {SINGLE_PACKAGE_FILE}
    assert main(["package", "lint", "--package", str(draft), "--json"]) == 1
    issues = json.loads(capsys.readouterr().out)["data"]["issues"]
    assert {issue["file"] for issue in issues} == {SINGLE_PACKAGE_FILE}
    assert {"package.package_slug", "sources", "localization", "spec.requests"} <= {
        issue["field"] for issue in issues
    }
    target = tmp_path / "workspace"
    before = single.read_bytes()
    assert main(["workspace", "init", str(target), "--from-package", str(single.parent),
                 "--parameter", 'project_analysis.outcome_session="2024-01-04"', "--json"]) == 0
    capsys.readouterr()
    package = load_research_package(target / "package")
    node = next(item for item in package.spec_payload["graph"]["nodes"] if item["node_id"] == "project_analysis")
    assert node["parameters"]["outcome_session"] == "2024-01-04"
    assert {path.name for path in (target / "package").iterdir()} == {SINGLE_PACKAGE_FILE}
    assert single.read_bytes() == before


def test_expanding_multiple_variants_preserves_single_layout(layouts, tmp_path):
    _, single = layouts
    base = load_research_package(single.parent)
    manifest = tmp_path / "variants.json"
    manifest.write_text(json.dumps(dict(
        contract_version=VARIANT_SET_VERSION, base_package_hash=base.package_hash,
        variants=[dict(variant_id=f"variant_{day}", package_slug=f"variant_{day}", display_name=f"日期 {day}",
                       package_version=base.package_version, graph_id=f"graph_{day}",
                       parameter_overrides=[dict(node_id="project_analysis", parameter_name="outcome_session",
                                                 value=f"2024-01-0{day}")]) for day in (4, 5)],
    )), encoding="utf-8")
    output = expand_research_package_variants(base_root=single.parent, manifest_path=manifest,
                                               output_root=tmp_path / "variants")
    for day, variant in zip((4, 5), output["variants"], strict=True):
        root = Path(variant["path"])
        spec = yaml.safe_load((root / SINGLE_PACKAGE_FILE).read_text(encoding="utf-8"))["spec"]
        assert not (root / "spec/research.yaml").exists()
        node = next(item for item in spec["graph"]["nodes"] if item["node_id"] == "project_analysis")
        assert node["parameters"]["outcome_session"] == f"2024-01-0{day}"


def test_source_import_updates_single_document(tmp_path, capsys):
    source = copy_observation_package(tmp_path / "split")
    single = _write_single(source, tmp_path / "single")
    material = tmp_path / "materials"
    material.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    (material / "paper.txt").write_text("合成研究来源", encoding="utf-8")
    assert main(["package", "source-import", "--package", str(single.parent),
                 "--source-id", "reference_paper", "--input-root", str(material), "--input-file", "paper.txt",
                 "--archive-root", str(archive), "--media-type", "text/plain", "--json"]) == 0
    capsys.readouterr()
    package = load_research_package(single.parent)
    assert package.sources[0].provenance.mode == "archived_snapshot"
    assert not (single.parent / "sources").exists()


def test_single_package_passes_formal_lint_and_admission(tmp_path, capsys):
    from examples.turnover_factor.run import prepare

    materials = tmp_path / "materials"
    materials.mkdir()
    split, bundle, archive = prepare(materials)
    single = _write_single(split, tmp_path / "single")
    common = ["--catalog-lock", str(materials / "catalog"), "--extension-bundle", str(bundle), "--json"]
    assert main(["package", "lint", "--package", str(single.parent), *common]) == 0
    assert json.loads(capsys.readouterr().out)["data"]["package_hash"] == load_research_package(split).package_hash
    plans = []
    for index, root in enumerate((split, single.parent)):
        assert main(["package", "admit", "--package", str(root), *common,
                     "--input-snapshot-manifest", str(archive), "--output", str(tmp_path / f"plan-{index}")]) == 0
        plans.append(json.loads(capsys.readouterr().out)["data"]["package_plan_hash"])
    assert plans[0] == plans[1]


def test_workspace_init_single_file_and_fast_yaml_roundtrip(tmp_path, capsys):
    from research_pipeline.platform.canonical import dump_yaml_text, load_yaml_text

    ws = tmp_path / "ws-single"
    assert main(["workspace", "init", str(ws), "--single-file", "--summary"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["summary"]["command_status"] == "pass"
    assert (ws / "package" / SINGLE_PACKAGE_FILE).is_file()
    assert not (ws / "package" / "package.yaml").exists()

    payload = load_yaml_text((ws / "package" / SINGLE_PACKAGE_FILE).read_text(encoding="utf-8"))
    assert load_yaml_text(dump_yaml_text(payload)) == payload

    assert main([
        "workspace", "init", str(tmp_path / "ws-conflict"),
        "--single-file", "--from-package", str(ws / "package"), "--summary",
    ]) == 1
    err = json.loads(capsys.readouterr().out)
    assert "不能与 --from-package 同时使用" in err["message"]


def test_is_link_handles_non_windows_stat_without_mount_point_tag(tmp_path, monkeypatch):
    from research_pipeline.packages import store

    sample = tmp_path / "regular.yaml"
    sample.write_text("ok: true\n", encoding="utf-8")
    # 模拟 Linux 环境：stat 模块不存在 Windows 专属的 IO_REPARSE_TAG_MOUNT_POINT
    monkeypatch.delattr(store.stat, "IO_REPARSE_TAG_MOUNT_POINT", raising=False)
    assert store._is_link(sample) is False
