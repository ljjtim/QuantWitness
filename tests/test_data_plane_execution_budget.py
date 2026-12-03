from __future__ import annotations

from dataclasses import replace
from datetime import datetime
import json
from pathlib import Path
import subprocess
from types import SimpleNamespace
import sys
import time
from zoneinfo import ZoneInfo

import duckdb
import psutil
import pyarrow as pa
import pytest


from research_pipeline.data_plane import (
    DataPlaneExecutionBudget,
    DuckDBColumnarProvider,
    InstantRangeV2,
    ProviderExecutionError,
    QueryBudget,
)
from research_pipeline.data_plane.execution_budget import (
    bind_data_plane_request_budgets,
    build_provider_execution_plan,
)
from research_pipeline.data_plane.query_ir import QUERY_IR_V2_VERSION
from research_pipeline.runtime import ResourceBudget, RuntimeContractError
from research_pipeline.application.research_plan_store import (
    _validate_execution_estimate_budget,
)
from research_pipeline.application import research_plan as research_plan_service

from test_data_plane_provider_contract import _execution_estimate, _plan
from provider_memory_probe import CASE_ROWS, EXPECTED_OUTPUT_ROWS


PROVIDER_MEMORY_PROBE = Path(__file__).with_name("provider_memory_probe.py")


def test_provider_budget_is_not_reported_as_total_runtime_bound() -> None:
    original = _plan(max_bytes=1_000_000, batch_size=128)
    larger_output = replace(
        original,
        query=replace(
            original.query,
            budget=QueryBudget(
                original.query.budget.max_rows,
                9_000_000,
                original.query.budget.batch_size,
            ),
        ),
    )
    budget = DataPlaneExecutionBudget(
        memory_bytes=256 * 1024 * 1024,
        temp_bytes=0,
        cpu_slots=2,
    )

    first = build_provider_execution_plan(original, budget)
    second = build_provider_execution_plan(larger_output, budget)

    assert first.duckdb_memory_bytes == second.duckdb_memory_bytes
    assert first.batch_rows == second.batch_rows
    assert (
        first.duckdb_memory_bytes
        + first.batch_writer_memory_bytes
        + first.process_reserve_bytes
        == budget.memory_bytes
    )
    assert "bounded_runtime_bytes" not in first.to_dict()
    assert "bounded_batch_and_writer_bytes" not in first.to_dict()
    assert first.approved_process_memory_bytes == budget.memory_bytes
    assert original.query.budget.max_bytes != larger_output.query.budget.max_bytes


def test_resource_budget_allows_zero_temp_but_not_negative() -> None:
    budget = ResourceBudget(
        memory_bytes=1024,
        cpu_slots=1,
        temp_bytes=0,
        wall_seconds=1,
    )
    assert DataPlaneExecutionBudget.from_resource_budget(budget).temp_bytes == 0
    with pytest.raises(RuntimeContractError, match="temp_bytes"):
        ResourceBudget(1024, 1, -1, 1)


def _minute_query():
    query = _plan().query
    timezone = ZoneInfo("Asia/Shanghai")
    return replace(
        query,
        time_range=InstantRangeV2(
            datetime(2022, 1, 1, tzinfo=timezone),
            datetime(2022, 2, 1, tzinfo=timezone),
        ),
        as_of="2022-02-01T00:00:00+08:00",
        ir_version=QUERY_IR_V2_VERSION,
    )


def _resource_node(node_id: str, budget: ResourceBudget):
    return SimpleNamespace(node_id=node_id, resource_budget=budget)


def _recipe_node(node_id: str, operator_id: str, parameters=None):
    return SimpleNamespace(
        node_id=node_id,
        operator_id=operator_id,
        parameters={} if parameters is None else parameters,
    )


def test_requests_use_their_actual_data_node_resource_budget() -> None:
    daily_budget = ResourceBudget(4 * 1024**3, 4, 8 * 1024**3, 1)
    minute_budget = ResourceBudget(2 * 1024**3, 8, 4 * 1024**3, 1)
    budgets = bind_data_plane_request_budgets(
        request_queries={"daily": _plan().query, "minute": _minute_query()},
        recipe_nodes=(
            _recipe_node("daily_data", "data.columnar.materialize"),
            _recipe_node(
                "minute_scan",
                "data.minute.scan",
                {"request_ids": ("minute",)},
            ),
        ),
        dag=SimpleNamespace(
            nodes=(
                _resource_node("daily_data", daily_budget),
                _resource_node("minute_scan", minute_budget),
            )
        ),
    )

    assert budgets["daily"].to_dict() == {
        "memory_bytes": daily_budget.memory_bytes,
        "temp_bytes": daily_budget.temp_bytes,
        "cpu_slots": daily_budget.cpu_slots,
    }
    assert budgets["minute"].to_dict() == {
        "memory_bytes": minute_budget.memory_bytes,
        "temp_bytes": minute_budget.temp_bytes,
        "cpu_slots": minute_budget.cpu_slots,
    }


def test_minute_request_resource_binding_rejects_missing_owner() -> None:
    request_queries = {"minute": _minute_query()}
    with pytest.raises(ProviderExecutionError, match="至少绑定一个"):
        bind_data_plane_request_budgets(
            request_queries=request_queries,
            recipe_nodes=(),
            dag=SimpleNamespace(nodes=()),
        )


@pytest.mark.parametrize("reverse", [False, True])
def test_shared_minute_request_uses_common_resource_budget(reverse) -> None:
    request_queries = {"minute": _minute_query()}
    first = ResourceBudget(1024, 4, 256, 1)
    second = ResourceBudget(2048, 2, 128, 1)
    recipe_nodes = (
        _recipe_node("scan_a", "data.minute.scan", {"request_ids": ["minute"]}),
        _recipe_node("scan_b", "data.minute.scan", {"request_ids": ["minute"]}),
    )
    budgets = bind_data_plane_request_budgets(
        request_queries=request_queries,
        recipe_nodes=tuple(reversed(recipe_nodes)) if reverse else recipe_nodes,
        dag=SimpleNamespace(nodes=(
            _resource_node("scan_a", first), _resource_node("scan_b", second),
        )),
    )
    assert budgets["minute"] == DataPlaneExecutionBudget(1024, 128, 2)


def test_non_minute_request_cannot_use_minute_scan_budget() -> None:
    resource = ResourceBudget(1024, 1, 0, 1)
    with pytest.raises(ProviderExecutionError, match="非分钟"):
        bind_data_plane_request_budgets(
            request_queries={"daily": _plan().query},
            recipe_nodes=(
                _recipe_node(
                    "scan",
                    "data.minute.scan",
                    {"request_ids": ["daily"]},
                ),
            ),
            dag=SimpleNamespace(nodes=(_resource_node("scan", resource),)),
        )


def test_plan_store_rechecks_each_request_against_its_own_node_budget() -> None:
    daily_resource = ResourceBudget(256 * 1024**2, 2, 0, 1)
    minute_resource = ResourceBudget(384 * 1024**2, 4, 32 * 1024**2, 1)
    recipe_nodes = (
        _recipe_node("daily_data", "data.columnar.materialize"),
        _recipe_node(
            "minute_scan",
            "data.minute.scan",
            {"request_ids": ["minute"]},
        ),
    )
    dag = SimpleNamespace(
        nodes=(
            _resource_node("daily_data", daily_resource),
            _resource_node("minute_scan", minute_resource),
        )
    )
    daily_budget = DataPlaneExecutionBudget.from_resource_budget(daily_resource)
    minute_budget = DataPlaneExecutionBudget.from_resource_budget(minute_resource)
    estimates = {
        "daily": _execution_estimate(_plan(), daily_budget),
        "minute": _execution_estimate(_plan(), minute_budget),
    }
    request_queries = {"daily": _plan().query, "minute": _minute_query()}

    _validate_execution_estimate_budget(
        plan=SimpleNamespace(recipe=SimpleNamespace(nodes=recipe_nodes)),
        dag=dag,
        estimates=estimates,
        request_queries=request_queries,
    )
    with pytest.raises(ValueError, match="ResourceBudget 不一致"):
        _validate_execution_estimate_budget(
            plan=SimpleNamespace(recipe=SimpleNamespace(nodes=recipe_nodes)),
            dag=dag,
            estimates={
                **estimates,
                "minute": replace(
                    estimates["minute"],
                    execution_memory_bytes=daily_budget.memory_bytes,
                    execution_temp_bytes=daily_budget.temp_bytes,
                    execution_cpu_slots=daily_budget.cpu_slots,
                    provider_duckdb_memory_bytes=(
                        estimates["minute"].provider_duckdb_memory_bytes
                        - (
                            minute_budget.memory_bytes
                            - daily_budget.memory_bytes
                        )
                    ),
                ),
            },
            request_queries=request_queries,
        )


def test_unbounded_variable_width_field_is_rejected() -> None:
    plan = _plan(instruments=("000001.XSHE",))
    unbounded = replace(
        plan,
        instrument_field="fld_equity_daily_close",
    )
    with pytest.raises(ProviderExecutionError, match="变长列"):
        build_provider_execution_plan(
            unbounded,
            DataPlaneExecutionBudget(256 * 1024 * 1024, 0, 1),
        )


def test_large_requested_batch_keeps_one_execution_batch_for_duckdb() -> None:
    plan = _plan(batch_size=10**9)
    budget = DataPlaneExecutionBudget(
        memory_bytes=256 * 1024 * 1024,
        temp_bytes=1024 * 1024,
        cpu_slots=1,
    )

    allocation = build_provider_execution_plan(plan, budget)

    assert allocation.batch_rows < plan.query.budget.batch_size
    assert allocation.duckdb_memory_bytes >= allocation.max_batch_bytes
    assert (
        allocation.duckdb_memory_bytes
        + allocation.batch_writer_memory_bytes
        + allocation.process_reserve_bytes
        == budget.memory_bytes
    )


def test_below_calibrated_provider_budget_is_rejected_before_scan() -> None:
    with pytest.raises(ProviderExecutionError, match="256 MiB"):
        build_provider_execution_plan(
            _plan(),
            DataPlaneExecutionBudget(255 * 1024**2, 0, 1),
        )


def test_package_admit_rejects_low_provider_budget_before_inspector(
    tmp_path,
    monkeypatch,
) -> None:
    database = tmp_path / "readonly.duckdb"
    database.write_text("只用于验证准入顺序", encoding="utf-8")
    query = _plan().query
    inspector_opened = False

    monkeypatch.setattr(
        research_plan_service,
        "compile_package_queries",
        lambda _package: SimpleNamespace(
            request_ids=("prices",),
            queries=(query,),
        ),
    )

    def forbidden_inspector(*_args, **_kwargs):
        nonlocal inspector_opened
        inspector_opened = True
        raise AssertionError("低预算不应创建数据源 inspector")

    monkeypatch.setattr(
        research_plan_service,
        "DuckDBSourceInspector",
        forbidden_inspector,
    )
    with pytest.raises(ProviderExecutionError, match="256 MiB"):
        research_plan_service._auto_admit_queries(
            SimpleNamespace(),
            catalog=SimpleNamespace(binding_resolutions={}),
            data_db=database,
            source_db=(),
            execution_budgets={
                "prices": DataPlaneExecutionBudget(255 * 1024**2, 0, 1)
            },
        )
    assert inspector_opened is False


def _process_tree_rss(pid: int) -> int:
    try:
        root = psutil.Process(pid)
        return sum(
            process.memory_info().rss
            for process in (root, *root.children(recursive=True))
            if process.is_running()
        )
    except (psutil.Error, OSError):
        return 0


def _run_fresh_provider_probe(shape: str) -> dict[str, object]:
    process = subprocess.Popen(
        [sys.executable, str(PROVIDER_MEMORY_PROBE), "--shape", shape],
        cwd=PROVIDER_MEMORY_PROBE.parents[1],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 120
    external_peak_rss = 0
    while process.poll() is None:
        external_peak_rss = max(external_peak_rss, _process_tree_rss(process.pid))
        if time.monotonic() >= deadline:
            process.kill()
            stdout, stderr = process.communicate()
            pytest.fail(
                f"{shape} provider 隔离探针超时；stdout={stdout!r}; stderr={stderr!r}"
            )
        time.sleep(0.005)
    stdout, stderr = process.communicate()
    assert process.returncode == 0, (
        f"{shape} provider 隔离探针失败；stdout={stdout!r}; stderr={stderr!r}"
    )
    payload = json.loads(stdout)
    payload["external_peak_process_tree_rss_bytes"] = external_peak_rss
    return payload


def test_fresh_process_real_duckdb_queries_stay_within_approved_process_tree_envelope() -> None:
    observations = {
        shape: _run_fresh_provider_probe(shape)
        for shape in ("fixed", "variable", "sort_window")
    }

    for shape, observation in observations.items():
        assert observation["fixture_rows"] == CASE_ROWS[shape]
        assert observation["rows_read"] == EXPECTED_OUTPUT_ROWS[shape]
        assert observation["arrow_bytes_read"] > 0
        assert observation["process_read_bytes"] >= 0
        assert observation["measurement_status"] == "available"
        assert observation["max_processes"] >= 1
        assert (
            observation["peak_process_tree_rss_bytes"]
            <= observation["approved_memory_bytes"]
        )
        assert (
            observation["external_peak_process_tree_rss_bytes"]
            <= observation["approved_memory_bytes"]
        )
        assert observation["peak_temp_bytes"] <= observation["approved_temp_bytes"]
        allocation = observation["allocation"]
        assert (
            allocation["duckdb_memory_bytes"]
            + allocation["batch_writer_memory_bytes"]
            + allocation["process_reserve_bytes"]
            == allocation["approved_process_memory_bytes"]
        )
        assert len(observation["output_identity"]) == 64


class _FakeConnection:
    def __init__(self, schema: pa.Schema) -> None:
        self.schema = schema
        self.statements: list[str] = []
        self.calls = []
        self.closed = False
        self.batch_rows = None

    def execute(self, sql, params=None):
        self.calls.append((str(sql), params))
        self.statements.append(str(sql))
        return self

    def fetchone(self):
        return None

    def to_arrow_reader(self, batch_rows):
        self.batch_rows = batch_rows
        return pa.RecordBatchReader.from_batches(self.schema, [])

    def close(self):
        self.closed = True


def test_duckdb_provider_consumes_execution_budget_and_cleans_temp(
    tmp_path,
    monkeypatch,
) -> None:
    plan = _plan(batch_size=128)
    schema = pa.schema(
        [
            ("fld_equity_daily_date", pa.date32()),
            ("fld_equity_daily_code", pa.string()),
            ("fld_equity_daily_close", pa.float64()),
        ]
    )
    connection = _FakeConnection(schema)
    monkeypatch.setitem(
        sys.modules,
        "duckdb",
        SimpleNamespace(connect=lambda *args, **kwargs: connection, Error=duckdb.Error),
    )
    database = tmp_path / "source.placeholder"
    database.write_bytes(b"not-a-database")
    scratch = tmp_path / "scratch"
    admitted_budget = DataPlaneExecutionBudget(
        memory_bytes=256 * 1024 * 1024,
        temp_bytes=16 * 1024 * 1024,
        cpu_slots=2,
    )
    budget = DataPlaneExecutionBudget(
        memory_bytes=512 * 1024 * 1024,
        temp_bytes=32 * 1024 * 1024,
        cpu_slots=4,
    )
    allocation = build_provider_execution_plan(plan, budget)

    with DuckDBColumnarProvider(database).open_stream(
        plan,
        execution_budget=budget,
        execution_estimate=_execution_estimate(plan, admitted_budget),
        scratch_root=scratch,
    ) as stream:
        assert list(stream) == []

    assert connection.closed is True
    assert f"SET threads = {budget.cpu_slots}" in connection.statements
    assert (
        f"SET memory_limit = '{allocation.duckdb_memory_bytes}B'"
        in connection.statements
    )
    assert (
        ("SET max_temp_directory_size = ?", [f"{budget.temp_bytes}B"])
        in connection.calls
    )
    assert not tuple(scratch.glob("duckdb-temp-*"))
