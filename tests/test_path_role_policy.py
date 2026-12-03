from __future__ import annotations

import json
import os
from types import SimpleNamespace

import pytest

from research_pipeline.cli import main
from research_pipeline.data_plane import PathRolePolicy, SnapshotIntegrityError


@pytest.mark.parametrize(
    ("roles", "left", "right"),
    (
        ({"input_root": "shared", "output_root": "shared"}, "input_root", "output_root"),
        ({"input_root": "shared", "output_root": "shared/output"}, "input_root", "output_root"),
        ({"input_root": "shared/input", "output_root": "shared"}, "input_root", "output_root"),
        ({"output_root": "shared", "staging_root": "shared/staging"}, "output_root", "staging_root"),
    ),
)
def test_path_role_policy_rejects_equal_and_nested_roles(tmp_path, roles, left, right) -> None:
    paths = {role: tmp_path / value for role, value in roles.items()}
    with pytest.raises(SnapshotIntegrityError) as raised:
        PathRolePolicy().validate(paths)
    message = str(raised.value)
    assert left in message and right in message
    assert str(tmp_path) not in message


def test_read_only_roles_may_share_a_root_but_output_may_not_overlap(tmp_path) -> None:
    policy = PathRolePolicy()
    resolved = policy.validate(
        {
            "catalog_input": tmp_path / "inputs",
            "plan_input": tmp_path / "inputs/plan",
            "run_output": tmp_path / "run",
        },
        read_only_roles=("catalog_input", "plan_input"),
    )
    assert resolved["run_output"] == (tmp_path / "run").resolve()
    with pytest.raises(SnapshotIntegrityError, match="catalog_input.*run_output"):
        policy.validate(
            {
                "catalog_input": tmp_path / "inputs",
                "run_output": tmp_path / "inputs/run",
            },
            read_only_roles=("catalog_input",),
        )


def test_path_error_reports_roles_without_secret_path(tmp_path) -> None:
    secret = "password=do-not-log"
    with pytest.raises(SnapshotIntegrityError) as raised:
        PathRolePolicy().validate(
            {
                "database_input": tmp_path / secret,
                "artifact_output": tmp_path / secret / "artifacts",
            }
        )
    assert "database_input" in str(raised.value)
    assert "artifact_output" in str(raised.value)
    assert secret not in str(raised.value)


def test_existing_hardlink_alias_is_treated_as_same_path(tmp_path) -> None:
    database = tmp_path / "database.duckdb"
    alias = tmp_path / "alias.duckdb"
    database.write_bytes(b"identity")
    os.link(database, alias)
    with pytest.raises(SnapshotIntegrityError, match="database_input.*handoff_output"):
        PathRolePolicy().validate(
            {
                "database_input": database,
                "handoff_output": alias,
            },
            read_only_roles=("database_input",),
        )


def test_run_cli_rejects_nested_outputs_before_reading_plan(tmp_path, capsys) -> None:
    database = tmp_path / "data.duckdb"
    database.write_bytes(b"read-only-fixture")
    output = tmp_path / "output"
    code = main(
        [
            "run",
            "--plan",
            str(tmp_path / "missing-plan"),
            "--data-db",
            str(database),
            "--artifact-root",
            str(output),
            "--handoff-out",
            str(tmp_path / "handoff.json"),
            "--run-root",
            str(output / "run"),
            "--result-store",
            str(tmp_path / "results"),
            "--clock",
            "2026-07-18T00:00:00+08:00",
            "--json",
        ]
    )
    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert code == 1
    assert payload["error_code"] == "snapshot_integrity_invalid"
    assert "artifact_output" in payload["message"]
    assert "run_output" in payload["message"]
    assert "missing-plan" not in payload["message"]


def test_unknown_read_only_role_is_rejected() -> None:
    with pytest.raises(SnapshotIntegrityError, match="只读路径角色"):
        PathRolePolicy().validate(
            {"input_root": SimpleNamespace()},
            read_only_roles=("missing_role",),
        )
