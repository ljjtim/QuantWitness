"""S-01 的隔离 provider 资源探针；由 pytest 在全新进程中调用。"""

from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import date
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from typing import Mapping

import duckdb
import psutil


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from research_pipeline.catalog.discovery import ObjectExecutionEvidence  # noqa: E402
from research_pipeline.data_plane import (  # noqa: E402
    DataPlaneExecutionBudget,
    DuckDBColumnarProvider,
)
from research_pipeline.data_plane.execution_budget import (  # noqa: E402
    build_provider_execution_plan,
)
from research_pipeline.data_plane.execution_estimate import (  # noqa: E402
    build_execution_estimate,
)
from research_pipeline.platform import typed_canonical_hash  # noqa: E402
from research_pipeline.runtime import ResourceUsageSampler  # noqa: E402

from test_data_plane_provider_contract import _plan  # noqa: E402


MIB = 1024**2
APPROVED_MEMORY_BYTES = 256 * MIB
APPROVED_TEMP_BYTES = 256 * MIB
BATCH_ROWS = 32_768
CASE_ROWS = {
    "fixed": 200_000,
    "variable": 160_000,
    "sort_window": 300_000,
}
EXPECTED_OUTPUT_ROWS = {
    "fixed": 200_000,
    "variable": 160_000,
    "sort_window": 18,
}


def _build_plan(shape: str):
    plan = _plan(
        max_rows=CASE_ROWS[shape],
        max_bytes=128 * MIB,
        batch_size=BATCH_ROWS,
        end=date(2025, 1, 10),
    )
    if shape == "variable":
        query = replace(plan.query, filters=())
        columns = tuple(
            (field_id, "payload" if field_id == "fld_equity_daily_close" else column)
            for field_id, column in plan.columns
        )
        field_types = tuple(
            (field_id, "string" if field_id == "fld_equity_daily_close" else field_type)
            for field_id, field_type in plan.field_types
        )
        return replace(plan, query=query, columns=columns, field_types=field_types)
    if shape == "sort_window":
        return replace(plan, object_name="window_price")
    return plan


def _create_fixture(root: Path, shape: str) -> Path:
    database = root / "source.duckdb"
    with duckdb.connect(str(database)) as connection:
        if shape == "variable":
            connection.execute(
                "CREATE TABLE daily_price_unadjusted AS "
                "SELECT DATE '2025-01-02' + (range % 9)::INTEGER AS date, "
                "CASE WHEN range % 2 = 0 THEN '000001.XSHE' ELSE '600000.XSHG' END AS code, "
                "repeat('x', 256) AS payload FROM range(?)",
                [CASE_ROWS[shape]],
            )
        else:
            connection.execute(
                "CREATE TABLE daily_price_unadjusted AS "
                "SELECT DATE '2025-01-02' + (range % 9)::INTEGER AS date, "
                "CASE WHEN range % 2 = 0 THEN '000001.XSHE' ELSE '600000.XSHG' END AS code, "
                "(range % 1000)::DOUBLE AS close FROM range(?)",
                [CASE_ROWS[shape]],
            )
        if shape == "sort_window":
            connection.execute(
                "CREATE VIEW window_price AS SELECT date, code, close "
                "FROM daily_price_unadjusted QUALIFY "
                "ROW_NUMBER() OVER (PARTITION BY date, code ORDER BY close DESC) = 1"
            )
    return database


def _io_read_bytes() -> int:
    try:
        root = psutil.Process(os.getpid())
        processes = [root, *root.children(recursive=True)]
        return sum(
            int(process.io_counters().read_bytes)
            for process in processes
            if process.is_running()
        )
    except (psutil.Error, OSError):
        return 0


def _execution_evidence(plan, shape: str) -> ObjectExecutionEvidence:
    variable_widths = {
        "fld_equity_daily_code": 12,
    }
    if shape == "variable":
        variable_widths["fld_equity_daily_close"] = 256
    return ObjectExecutionEvidence(
        object_name=plan.object_name,
        object_kind="view" if shape == "sort_window" else "physical_table",
        dependency_chain=(
            ("window_price", "daily_price_unadjusted")
            if shape == "sort_window"
            else ("daily_price_unadjusted",)
        ),
        source_rows_upper=CASE_ROWS[shape],
        expanded_rows_upper=None,
        variable_width_upper=tuple(sorted(variable_widths.items())),
        has_json_expansion=False,
        has_window=shape == "sort_window",
        has_order_by=shape == "sort_window",
        query_scope_hash=typed_canonical_hash(plan.query.to_dict()),
        database_revision="a" * 64,
        expansion_bound_method=None,
        dependency_edges=(
            (("window_price", "daily_price_unadjusted"),)
            if shape == "sort_window"
            else ()
        ),
    )


def run_probe(shape: str) -> Mapping[str, object]:
    with TemporaryDirectory(prefix=f"rp-s01-{shape}-") as raw_root:
        root = Path(raw_root)
        fixture_root = root / "fixture"
        fixture_root.mkdir()
        scratch = root / "provider-scratch"
        plan = _build_plan(shape)
        database = _create_fixture(fixture_root, shape)
        budget = DataPlaneExecutionBudget(
            APPROVED_MEMORY_BYTES,
            APPROVED_TEMP_BYTES,
            1,
        )
        evidence = _execution_evidence(plan, shape)
        estimate = build_execution_estimate(
            plan,
            evidence=evidence,
            execution_budget=budget,
        )
        allocation = build_provider_execution_plan(
            plan,
            budget,
            variable_width_upper=dict(evidence.variable_width_upper),
        )
        provider = DuckDBColumnarProvider(database)
        read_before = _io_read_bytes()
        rows_read = 0
        arrow_bytes_read = 0
        with ResourceUsageSampler(scratch, interval_seconds=0.005) as sampler:
            with provider.open_stream(
                plan,
                execution_budget=budget,
                execution_estimate=estimate,
                scratch_root=scratch,
            ) as stream:
                for batch in stream:
                    rows_read += int(batch.num_rows)
                    arrow_bytes_read += int(batch.nbytes)
        read_after = _io_read_bytes()
        result = {
            "shape": shape,
            "probe_pid": os.getpid(),
            "provider": "duckdb",
            "fixture_rows": CASE_ROWS[shape],
            "fixture_payload_bytes": 256 if shape == "variable" else 8,
            "rows_read": rows_read,
            "arrow_bytes_read": arrow_bytes_read,
            "process_read_bytes": max(0, read_after - read_before),
            "peak_process_tree_rss_bytes": sampler.peak_rss_bytes,
            "peak_temp_bytes": sampler.peak_scratch_bytes,
            "max_processes": sampler.max_processes,
            "measurement_status": sampler.measurement_status,
            "approved_memory_bytes": budget.memory_bytes,
            "approved_temp_bytes": budget.temp_bytes,
            "allocation": allocation.to_dict(),
        }
        return {
            **result,
            "output_identity": typed_canonical_hash(result),
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--shape", choices=tuple(CASE_ROWS), required=True)
    args = parser.parse_args()
    payload = run_probe(args.shape)
    if payload["rows_read"] != EXPECTED_OUTPUT_ROWS[args.shape]:
        raise RuntimeError("provider probe 输出行数与冻结 fixture 不一致")
    print(json.dumps(payload, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
