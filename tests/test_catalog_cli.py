from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from research_pipeline.catalog import load_declarative_catalog
from research_pipeline.cli import main


def _last_json(capsys: pytest.CaptureFixture[str]) -> dict[str, object]:
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def test_catalog_five_commands_expose_help() -> None:
    for command in ("discover", "validate", "compile", "drift", "docs"):
        assert main(["catalog", command, "--help"]) == 0


def test_catalog_cli_end_to_end_is_read_only_and_deterministic(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "fixture.duckdb"
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE bars(date DATE NOT NULL, code VARCHAR NOT NULL, close DOUBLE)")
        connection.execute("INSERT INTO bars VALUES ('2025-01-02', '000001.XSHE', 10.0)")
    before = source.read_bytes()
    inventory_path = tmp_path / "inventory.json"

    assert main(
        [
            "catalog", "discover",
            "--source-kind", "duckdb",
            "--source", str(source),
            "--object", "bars",
            "--profile", "source",
            "--environment", "test",
            "--output", str(inventory_path),
            "--json",
        ]
    ) == 0
    discovered = _last_json(capsys)
    schema_revision = discovered["data"]["inventory"]["schema_revision"]

    definition = tmp_path / "fixture.yaml"
    definition.write_text(
        f"""bundle_version: catalog-bundle-v1
coverage_slots:
  - {{slot_id: fixture_market, decision: approved, target_ids: [fixture.daily]}}
policies:
  - policy_id: available.fixture.v1
    policy_type: availability
    rules: {{available_after: completed_day}}
  - policy_id: drift.strict.v1
    policy_type: schema_drift
    rules: {{schema_changed: reject}}
  - policy_id: revision.none.v1
    policy_type: revision
    rules: {{mode: none}}
datasets:
  - dataset_id: fixture.daily
    market: cn_stock
    instrument_type: equity
    frequency: daily
    object_name: bars
    source_profile: source
    environment: test
    expected_schema_revision: {schema_revision}
    primary_key: [fld_fixture_date, fld_fixture_code]
    event_time_field: fld_fixture_date
    available_time_policy: available.fixture.v1
    fields:
      - {{field_id: fld_fixture_date, logical_name: fixture.date, physical_column: date, data_type: date32, semantic_type: date, unit: day, nullable: false, availability_policy: available.fixture.v1}}
      - {{field_id: fld_fixture_code, logical_name: fixture.code, physical_column: code, data_type: string, semantic_type: identifier, unit: dimensionless, nullable: false, availability_policy: available.fixture.v1}}
      - {{field_id: fld_fixture_close, logical_name: fixture.close, physical_column: close, data_type: float64, semantic_type: price, unit: CNY, nullable: true, availability_policy: available.fixture.v1}}
""",
        encoding="utf-8",
    )
    release = tmp_path / "release"
    docs = tmp_path / "catalog.md"
    approvals = tmp_path / "approvals.yaml"
    proposed = load_declarative_catalog(
        (definition,), allow_generated_approvals=True
    )
    approvals.write_text(
        yaml.safe_dump(
            {
                "approval_version": "catalog-approvals-v1",
                "decisions": [item.to_dict() for item in proposed.decisions],
            },
            allow_unicode=True,
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    assert main(["catalog", "validate", "--definition", str(definition), "--approvals", str(approvals), "--json"]) == 0
    _last_json(capsys)
    assert main(["catalog", "compile", "--definition", str(definition), "--approvals", str(approvals), "--output", str(release), "--json"]) == 0
    first_compile = _last_json(capsys)["data"]
    assert main(["catalog", "compile", "--definition", str(definition), "--approvals", str(approvals), "--output", str(release), "--json"]) == 0
    second_compile = _last_json(capsys)["data"]
    assert first_compile["compile_id"] == second_compile["compile_id"]
    assert first_compile["catalog_hash"] == second_compile["catalog_hash"]
    assert main(
        [
            "catalog", "drift",
            "--release", str(release),
            "--source-kind", "duckdb",
            "--source", str(source),
            "--dataset-id", "fixture.daily",
            "--profile", "source",
            "--environment", "test",
            "--json",
        ]
    ) == 0
    drift = _last_json(capsys)
    assert drift["data"]["attestation"]["passed"] is True
    assert main(["catalog", "docs", "--release", str(release), "--output", str(docs), "--json"]) == 0
    _last_json(capsys)

    assert docs.is_file()
    assert source.read_bytes() == before


def test_catalog_cli_has_stable_json_error_code(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(
        [
            "catalog", "validate",
            "--definition", "missing-catalog.yaml",
            "--json",
        ]
    )
    payload = _last_json(capsys)

    assert code == 1
    assert payload["status"] == "fail"
    assert payload["error_code"] == "io_error"
    assert payload["data"] is None


def test_catalog_compile_requires_independent_approvals(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    definition = tmp_path / "empty.yaml"
    definition.write_text(
        """bundle_version: catalog-bundle-v1
coverage_slots:
  - {slot_id: blocked_only, decision: blocked, target_ids: [blocked.dataset]}
policies: []
datasets:
  - dataset_id: blocked.dataset
    decision: blocked
    market: cn_stock
    instrument_type: equity
    frequency: daily
    object_name: absent
    primary_key: [absent]
    event_time_field: absent
    available_time_policy: absent
    fields: []
""",
        encoding="utf-8",
    )

    code = main(
        [
            "catalog", "compile",
            "--definition", str(definition),
            "--output", str(tmp_path / "release"),
            "--json",
        ]
    )
    payload = _last_json(capsys)

    assert code == 1
    assert payload["error_code"] == "value_error"
    assert "--approvals" in payload["message"]


def test_catalog_discover_refuses_to_overwrite_source(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "protected.duckdb"
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE t(id INTEGER)")
    before = source.read_bytes()

    code = main(
        [
            "catalog", "discover",
            "--source-kind", "duckdb",
            "--source", str(source),
            "--object", "t",
            "--profile", "source",
            "--environment", "test",
            "--output", str(source),
            "--json",
        ]
    )
    payload = _last_json(capsys)

    assert code == 1
    assert payload["error_code"] == "value_error"
    assert source.read_bytes() == before


def test_catalog_discover_refuses_output_inside_source_directory(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    protected = source / "inventory.json"

    code = main(
        [
            "catalog", "discover",
            "--source-kind", "parquet",
            "--source", str(source),
            "--object", "bars",
            "--profile", "source",
            "--environment", "test",
            "--output", str(protected),
            "--json",
        ]
    )
    payload = _last_json(capsys)

    assert code == 1
    assert payload["error_code"] == "snapshot_integrity_invalid"
    assert not protected.exists()


def test_catalog_outputs_work_from_explicit_paths_without_project_root(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("RESEARCH_PIPELINE_ROOT", raising=False)
    work = tmp_path / "work-not-a-project"
    work.mkdir()
    source = work / "bars.parquet"
    pq.write_table(pa.table({"date": ["2025-01-02"], "value": [10.0]}), source)
    original = source.read_bytes()
    inventory = work / "inventory.json"
    assert main([
        "catalog", "discover", "--source-kind", "parquet", "--source", str(source),
        "--object", "bars", "--profile", "source", "--environment", "test",
        "--output", str(inventory), "--json",
    ]) == 0
    assert _last_json(capsys)["status"] == "pass"

    definition = work / "catalog.yaml"
    definition.write_text(
        """bundle_version: catalog-bundle-v1
coverage_slots:
  - {slot_id: blocked_only, decision: blocked, target_ids: [blocked.dataset]}
policies: []
datasets:
  - dataset_id: blocked.dataset
    decision: blocked
    market: cn_stock
    instrument_type: equity
    frequency: daily
    object_name: absent
    primary_key: [absent]
    event_time_field: absent
    available_time_policy: absent
    fields: []
""",
        encoding="utf-8",
    )
    proposed = load_declarative_catalog((definition,), allow_generated_approvals=True)
    approvals = work / "approvals.yaml"
    approvals.write_text(
        yaml.safe_dump({
            "approval_version": "catalog-approvals-v1",
            "decisions": [item.to_dict() for item in proposed.decisions],
        }, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    release = work / "release"
    compile_args = [
        "catalog", "compile", "--definition", str(definition),
        "--approvals", str(approvals), "--output", str(release), "--json",
    ]
    assert main(compile_args) == 0
    assert _last_json(capsys)["status"] == "pass"
    docs = work / "catalog.md"
    assert main(["catalog", "docs", "--release", str(release), "--output", str(docs), "--json"]) == 0
    assert _last_json(capsys)["status"] == "pass"
    assert docs.is_file()
    assert source.read_bytes() == original

    assert main([*compile_args[:-3], "--output", str(work), "--json"]) == 1
    assert _last_json(capsys)["error_code"] == "snapshot_integrity_invalid"
    forbidden = release / "forbidden.md"
    assert main(["catalog", "docs", "--release", str(release), "--output", str(forbidden), "--json"]) == 1
    assert _last_json(capsys)["error_code"] == "value_error"
    assert not forbidden.exists()
