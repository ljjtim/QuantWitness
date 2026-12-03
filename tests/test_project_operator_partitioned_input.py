from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import numpy as np
import pytest

from research_pipeline.data_plane import (
    PartitionedDatasetRef,
    inspect_parquet_partition,
)
from research_pipeline.domain import load_session_policy_bundle
from research_pipeline.extensions import (
    AdmittedProjectOperatorRegistry,
    OperatorSpec,
    ParameterSpec,
    ParameterType,
    PortSpec,
    build_admitted_operator_registry,
    compile_project_operator_bundle,
    load_project_operator_declaration,
    project_source_hash,
    verify_project_operator_bundle,
)
from research_pipeline.platform import canonical_json, typed_canonical_hash
from research_pipeline.runtime.contracts import ArtifactRef, ResourceBudget
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry
from research_pipeline.runtime.project_operator_runtime import (
    ProjectRuntimeInput,
    execute_project_worker_attempt,
)
from research_pipeline.runtime.project_operator_worker import _session_bundle_for_partition


CHINA_TZ = timezone(timedelta(hours=8))
BUDGET = ResourceBudget(3 * 1024 * 1024 * 1024, 1, 64 * 1024 * 1024, 10)


def test_future_project_partition_rejects_reference_calendar_without_node_scope() -> None:
    bundle = load_session_policy_bundle()
    with pytest.raises(ValueError, match="project_partition_minute_scope_missing"):
        _session_bundle_for_partition("cn_future", {"minute_session_bundle_hash": bundle.bundle_hash})
    with pytest.raises(ValueError, match="project_partition_minute_scope_missing"):
        _session_bundle_for_partition("cn_future", {})
    with pytest.raises(ValueError, match="project_partition_minute_scope_missing"):
        _session_bundle_for_partition(
            "cn_future", {"minute_session_bundle_hash": "0" * 64}
        )
    assert _session_bundle_for_partition("cn_etf", {}) is None


def _write_month(root: Path, month: int, volume: float) -> Path:
    target = root / "stock" / "year=2023" / f"month={month:02d}" / "data.parquet"
    target.parent.mkdir(parents=True)
    timestamps = [
        datetime(2023, month, 1, 9, 31) + timedelta(minutes=index)
        if index < 120
        else datetime(2023, month, 1, 13, 1) + timedelta(minutes=index - 120)
        for index in range(240)
    ]
    pq.write_table(pa.table({
        "code": ["000001.XSHE"] * 240,
        "dt": timestamps,
        "volume": [volume] * 240,
    }), target)
    return target


def _write_month_days(
    root: Path,
    *,
    year: int,
    month: int,
    days: int,
) -> Path:
    target = (
        root
        / "stock"
        / f"year={year:04d}"
        / f"month={month:02d}"
        / "data.parquet"
    )
    target.parent.mkdir(parents=True)
    timestamps = []
    for day in range(1, days + 1):
        timestamps.extend(
            datetime(year, month, day, 9, 31) + timedelta(minutes=index)
            if index < 120
            else datetime(year, month, day, 13, 1)
            + timedelta(minutes=index - 120)
            for index in range(240)
        )
    pq.write_table(
        pa.table({
            "code": ["000001.XSHE"] * len(timestamps),
            "dt": timestamps,
            "volume": [100.0] * len(timestamps),
        }),
        target,
        row_group_size=137,
    )
    return target


def _dataset(root: Path) -> PartitionedDatasetRef:
    lineage = {
        "minute_asset_class": "cn_stock",
        "minute_session_policy_ref": "session.cn_stock.minute.v1",
        "interval_minutes": 1,
        "request_id": "raw_stock_minute",
    }
    partitions = tuple(
        inspect_parquet_partition(
            _write_month(root, month, float(month)),
            allowed_root=root,
            partition_key=f"2023-{month:02d}",
            logical_start=datetime(2023, month, 1, tzinfo=CHINA_TZ),
            logical_end=datetime(2023, month + 1, 1, tzinfo=CHINA_TZ),
            root_role="minute_data",
            source_kind="catalog_raw",
            sort_keys=("code", "dt"),
            lineage=lineage,
        )
        for month in (1, 2, 3)
    )
    return PartitionedDatasetRef(
        dataset_id="minute/test",
        timestamp_field="dt",
        instrument_field="code",
        instruments=("000001.XSHE",),
        allowed_columns=("code", "dt", "volume"),
        partitions=partitions,
        lineage=lineage,
    )


def _source(root: Path) -> Path:
    source = root / "source"
    source.mkdir(parents=True)
    (source / "operator.py").write_text(
        """import hashlib
import json
import pyarrow as pa
import pyarrow.parquet as pq

def _commit(path, port, artifact_type, relative_path, schema_hash):
    content = path.read_bytes()
    return {
        'port': port,
        'artifact_type': artifact_type,
        'relative_path': relative_path,
        'content_hash': hashlib.sha256(content).hexdigest(),
        'schema_hash': schema_hash,
        'byte_size': len(content),
    }

def run(context, inputs, output_root):
    partition = next(item for item in inputs if getattr(item, 'port', None) == 'bars')
    previous = 0
    for item in inputs:
        if getattr(item, 'port', None) == 'runtime_state':
            previous = json.loads((output_root.parent / item.relative_path).read_text('utf-8'))['rows']
    current = sum(
        batch.num_rows
        for batch in partition.iter_batches(columns=('code', 'dt', 'volume'), batch_size=1)
    )
    output = output_root / 'observations' / 'monthly_factor.parquet'
    output.parent.mkdir()
    pq.write_table(pa.table({'partition': [partition.partition_key], 'rows': [current]}), output)
    state = output_root / 'runtime-state' / 'state.json'
    state.parent.mkdir()
    state.write_text(json.dumps({'rows': previous + current}), encoding='utf-8')
    return {
        'outputs': _commit(
            output,
            'observations',
            'research.factor-observations.v1',
            'observations/monthly_factor.parquet',
            hashlib.sha256(b'analysis-schema').hexdigest(),
        ),
        'state': _commit(
            state,
            'runtime_state',
            'runtime.project-state',
            'runtime-state/state.json',
            hashlib.sha256(b'state-schema').hexdigest(),
        ),
    }
""",
        encoding="utf-8",
    )
    return source


def _registry(root: Path, *, extra_parameters=()) -> AdmittedProjectOperatorRegistry:
    source = _source(root)
    spec = OperatorSpec.build(
        operator_id="research.test.partitioned-project",
        operator_version="1.0.0",
        input_ports=(PortSpec("bars", "data.minute-bars.v1"),),
        output_ports=(PortSpec("observations", "research.factor-observations.v1"),),
        parameters=extra_parameters,
        strategy_roles=(),
        resource_profile=BUDGET.to_dict(),
        determinism_mode="deterministic",
        seed_policy="none",
        code_hash=project_source_hash(source),
        pit_capabilities=("pit.as_of.v1",),
    )
    bundle = compile_project_operator_bundle(
        source_root=source,
        output_root=root / "bundles",
        project_id="partitioned-project-test",
        operator_spec=spec,
        entry_module="operator",
        entry_function="run",
        dependency_lock={"numpy": np.__version__, "pyarrow": pa.__version__},
        registered_operator_specs=build_mainline_operator_registry().operator_specs,
        project_artifact_types=("research.factor-observations.v1",),
    )
    registry = build_admitted_operator_registry(
        (bundle,), builtin_registry=build_mainline_operator_registry()
    )
    assert isinstance(registry, AdmittedProjectOperatorRegistry)
    return registry


def _runtime_input(dataset: PartitionedDatasetRef) -> ProjectRuntimeInput:
    content = canonical_json({
        "contract_version": "runtime-minute-bars-artifact",
        "partitioned_dataset": dataset.to_dict(),
    }).encode("utf-8")
    digest = hashlib.sha256(content).hexdigest()
    return ProjectRuntimeInput(
        ArtifactRef("bars", "data.minute-bars.v1", digest, digest),
        content,
        typed_canonical_hash({"artifact_type": "data.minute-bars.v1"}),
    )


def _actual_dataset(root: Path) -> PartitionedDatasetRef:
    lineage = {
        "minute_asset_class": "cn_stock",
        "minute_session_policy_ref": "session.cn_stock.minute.v1",
        "interval_minutes": 1,
        "request_id": "raw_stock_minute",
    }
    partitions = tuple(
        inspect_parquet_partition(
            _write_month_days(root, year=2025, month=month, days=10),
            allowed_root=root,
            partition_key=f"2025-{month:02d}",
            logical_start=datetime(2025, month, 1, tzinfo=CHINA_TZ),
            logical_end=datetime(2025, month + 1, 1, tzinfo=CHINA_TZ),
            root_role="minute_data",
            source_kind="catalog_raw",
            sort_keys=("code", "dt"),
            lineage=lineage,
        )
        for month in (4, 5)
    )
    return PartitionedDatasetRef(
        dataset_id="minute/actual-project-bundle",
        timestamp_field="dt",
        instrument_field="code",
        instruments=("000001.XSHE",),
        allowed_columns=("code", "dt", "volume"),
        partitions=partitions,
        lineage=lineage,
    )


def _actual_registry(
    output_root: Path,
) -> tuple[AdmittedProjectOperatorRegistry, str]:
    project_root = Path(__file__).parents[1]
    extension_root = project_root / "project_extensions"
    source_root = extension_root / "minute_event_response"
    declaration = load_project_operator_declaration(
        extension_root / "minute_event_response.operator.yaml",
        source_root=source_root,
    )
    builtin = build_mainline_operator_registry()
    bundle = compile_project_operator_bundle(
        source_root=source_root,
        output_root=output_root,
        project_id=declaration.project_id,
        operator_spec=declaration.operator_spec,
        entry_module=declaration.entry_module,
        entry_function=declaration.entry_function,
        dependency_lock=declaration.dependency_lock,
        registered_operator_specs=builtin.operator_specs,
        project_artifact_types=declaration.project_artifact_types,
        permissions=declaration.permissions,
        reuse_scope=declaration.reuse_scope,
        parameter_preflight_module=declaration.parameter_preflight_module,
        parameter_preflight_function=declaration.parameter_preflight_function,
    )
    verify_project_operator_bundle(bundle)
    registry = build_admitted_operator_registry(
        (bundle,),
        builtin_registry=builtin,
    )
    return registry, next(iter(registry.implementation_identities))


def _actual_parameters() -> dict[str, str]:
    return {
        "decision_time": "2025-05-31T15:01:00+08:00",
        "factor_profile_json": json.dumps({
            "profile_id": "report-shape-raw-minute",
            "rolling_window_sessions": 20,
            "minimum_periods": 20,
            "dispersion_ddof": 0,
            "mean_weight": 0.5,
            "dispersion_weight": 0.5,
        }),
        "permitted_fields_json": json.dumps([
            "entity", "session", "row_id", "bar_index", "session_end_index",
            "bar_end", "available_at", "completed", "quality_pass", "volume",
        ]),
        "profile_json": json.dumps({
            "profile_id": "report-volume-top10",
            "entity_field": "entity",
            "session_field": "session",
            "row_id_field": "row_id",
            "bar_index_field": "bar_index",
            "session_end_index_field": "session_end_index",
            "bar_end_field": "bar_end",
            "available_time_field": "available_at",
            "completed_field": "completed",
            "quality_pass_field": "quality_pass",
            "metric_field": "volume",
            "selection_mode": "top_k",
            "top_k": 10,
            "quantile": None,
            "selection_tie_policy": "earliest_bar_then_row_id",
            "exclude_prefix_bars": 15,
            "min_spacing_bars": 5,
            "follow_window_bars": 5,
            "follow_aggregation": "sum",
            "event_aggregation": "mean",
            "gap_policy": "exclude_event",
            "cross_session_policy": "exclude_event",
        }),
    }


def test_project_worker_reads_one_month_and_carries_internal_state(tmp_path: Path) -> None:
    dataset_root = tmp_path / "minute-data"
    dataset = _dataset(dataset_root)
    registry = _registry(tmp_path / "project")
    implementation_id = next(iter(registry.implementation_identities))
    runtime_input = _runtime_input(dataset)

    first_root = tmp_path / "attempt-1"
    first_root.mkdir()
    first = execute_project_worker_attempt(
        registry=registry,
        implementation_id=implementation_id,
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-1",
        attempt_root=first_root,
        inputs=(runtime_input,),
        parameters={},
        fixed_clock="2026-08-25T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
        partition_key="2023-01",
        dataset_roots={"minute_data": dataset_root},
    )
    assert pq.read_table(first.outputs[0].path)["partition"].to_pylist() == [
        "2023-01"
    ]
    assert json.loads(first.state.path.read_text()) == {"rows": 240}
    assert not tuple((first_root / "inputs").rglob("*.parquet"))

    second_root = tmp_path / "attempt-2"
    second_root.mkdir()
    second = execute_project_worker_attempt(
        registry=registry,
        implementation_id=implementation_id,
        node_id="factor",
        run_id="run-1",
        attempt_id="attempt-2",
        attempt_root=second_root,
        inputs=(runtime_input,),
        parameters={},
        fixed_clock="2026-08-25T00:00:00+08:00",
        root_seed=0,
        budget=BUDGET,
        partition_key="2023-02",
        dataset_roots={"minute_data": dataset_root},
        state_in=first.state,
    )
    assert json.loads(second.state.path.read_text()) == {"rows": 480}
    assert not tuple((second_root / "inputs").rglob("*.parquet"))


def test_current_project_bundle_streams_partition_and_carries_state(
    tmp_path: Path,
) -> None:
    dataset_root = tmp_path / "minute-data"
    dataset = _actual_dataset(dataset_root)
    registry, implementation_id = _actual_registry(tmp_path / "current-bundle")
    runtime_input = _runtime_input(dataset)
    budget = ResourceBudget(3 * 1024 * 1024 * 1024, 1, 64 * 1024 * 1024, 300)

    first_root = tmp_path / "attempt-1"
    first_root.mkdir()
    first = execute_project_worker_attempt(
        registry=registry,
        implementation_id=implementation_id,
        node_id="factor",
        run_id="run-current-bundle",
        attempt_id="attempt-1",
        attempt_root=first_root,
        inputs=(runtime_input,),
        parameters=_actual_parameters(),
        fixed_clock="2026-08-25T00:00:00+08:00",
        root_seed=0,
        budget=budget,
        partition_key="2025-04",
        dataset_roots={"minute_data": dataset_root},
    )
    first_table = pq.read_table(first.outputs[0].path)
    assert first_table["factor_available"].to_pylist() == [False]
    assert first_table["observed_sessions"].to_pylist() == [[
        f"2025-04-{day:02d}" for day in range(1, 11)
    ]]
    assert first.state is not None

    second_root = tmp_path / "attempt-2"
    second_root.mkdir()
    second = execute_project_worker_attempt(
        registry=registry,
        implementation_id=implementation_id,
        node_id="factor",
        run_id="run-current-bundle",
        attempt_id="attempt-2",
        attempt_root=second_root,
        inputs=(runtime_input,),
        parameters=_actual_parameters(),
        fixed_clock="2026-08-25T00:00:00+08:00",
        root_seed=0,
        budget=budget,
        partition_key="2025-05",
        dataset_roots={"minute_data": dataset_root},
        state_in=first.state,
    )
    table = pq.read_table(second.outputs[0].path)
    assert table["rolling_observations"].to_pylist() == [20]
    assert table["factor_value"].to_pylist() == [2.5]
    assert second.state is not None
    assert not tuple(tmp_path.rglob("inputs/**/*.parquet"))


STREAM_BUDGET = ResourceBudget(3 * 1024 * 1024 * 1024, 1, 256 * 1024 * 1024, 30)
LARGE_BYTES = 40 * 1024 * 1024


def _streaming_registry(root: Path, *, minute: bool):
    source = root / "source"
    source.mkdir(parents=True)
    (source / "operator.py").write_text('''import hashlib
import json

def _write(path, prefix, size):
    digest = hashlib.sha256()
    with path.open('wb') as handle:
        handle.write(prefix)
        digest.update(prefix)
        remaining = max(0, size - len(prefix))
        chunk = b'x' * (1024 * 1024)
        while remaining:
            current = chunk[:min(remaining, len(chunk))]
            handle.write(current)
            digest.update(current)
            remaining -= len(current)
    return digest.hexdigest()

def _commit(path, port, kind, content_hash):
    return {'port': port, 'artifact_type': kind,
            'relative_path': path.name, 'content_hash': content_hash,
            'schema_hash': hashlib.sha256(b'streaming-test-schema').hexdigest(),
            'byte_size': path.stat().st_size}

def _state_chunks(prefix, size):
    yield prefix
    remaining = max(0, size - len(prefix))
    chunk = b'x' * (1024 * 1024)
    while remaining:
        current = chunk[:min(remaining, len(chunk))]
        yield current
        remaining -= len(current)

def run(context, inputs, output_root):
    source = next(item for item in inputs if item.port == 'bars')
    previous = 0
    for item in inputs:
        if item.port == 'runtime_state':
            with (output_root.parent / item.relative_path).open('rb') as handle:
                previous = int.from_bytes(handle.read(8), 'little')
    columns = ('code', 'dt', 'volume') if hasattr(source, 'partition_key') else ('value',)
    rows = 0
    digest = hashlib.sha256()
    max_batch = 0
    for batch in source.iter_batches(columns=columns, batch_size=113):
        rows += batch.num_rows
        max_batch = max(max_batch, batch.num_rows)
        if columns == ('value',):
            for value in batch.column(0).to_pylist():
                digest.update(str(value).encode('ascii') + b',')
    payload = json.dumps({'rows': rows, 'cumulative': previous + rows,
                          'row_hash': digest.hexdigest(), 'max_batch': max_batch},
                         sort_keys=True).encode('utf-8')
    output = output_root / 'output.bin'
    output_hash = _write(output, payload, context.parameters['output_bytes'])
    state = output_root.write_state(
        relative_path='state.bin', schema_hash=hashlib.sha256(b'streaming-test-schema').hexdigest(),
        chunks=_state_chunks((previous + rows).to_bytes(8, 'little'), context.parameters['state_bytes']))
    return {'outputs': _commit(output, 'observations', 'research.factor-observations.v1', output_hash),
            'state': state}
''', encoding="utf-8")
    spec = OperatorSpec.build(
        operator_id="research.test.streaming-project", operator_version="1.0.0",
        input_ports=(PortSpec("bars", "data.minute-bars.v1" if minute else "research.factor-observations.v1"),),
        output_ports=(PortSpec("observations", "research.factor-observations.v1"),),
        parameters=(ParameterSpec("output_bytes", ParameterType.INTEGER), ParameterSpec("state_bytes", ParameterType.INTEGER)),
        strategy_roles=(), resource_profile=STREAM_BUDGET.to_dict(),
        determinism_mode="deterministic", seed_policy="none",
        code_hash=project_source_hash(source), pit_capabilities=("pit.as_of.v1",),
    )
    bundle = compile_project_operator_bundle(
        source_root=source, output_root=root / "bundles", project_id="streaming-project-test",
        operator_spec=spec, entry_module="operator", entry_function="run", dependency_lock={},
        registered_operator_specs=build_mainline_operator_registry().operator_specs,
        project_artifact_types=("research.factor-observations.v1",),
    )
    return build_admitted_operator_registry((bundle,), builtin_registry=build_mainline_operator_registry())


def _stream_attempt(root, registry, runtime_input, *, dataset_root=None, month=1,
                    state=None, output_bytes=0, state_bytes=8):
    root.mkdir()
    return execute_project_worker_attempt(
        registry=registry, implementation_id=next(iter(registry.implementation_identities)),
        node_id="factor", run_id="stream-run", attempt_id=root.name, attempt_root=root,
        inputs=(runtime_input,), parameters={"output_bytes": output_bytes, "state_bytes": state_bytes},
        fixed_clock="2026-08-25T00:00:00+08:00", root_seed=0, budget=STREAM_BUDGET,
        partition_key=None if dataset_root is None else f"2023-{month:02d}",
        dataset_roots=None if dataset_root is None else {"minute_data": dataset_root},
        state_in=state,
    )


def _reject_parent_artifact_read_bytes(monkeypatch):
    original = Path.read_bytes

    def bounded(path):
        if path.suffix in {".bin", ".parquet"}:
            raise AssertionError(f"父进程整文件读取: {path}")
        return original(path)

    monkeypatch.setattr(Path, "read_bytes", bounded)


def test_large_project_output_commits_without_parent_read_bytes(tmp_path, monkeypatch):
    from research_pipeline.runtime import ResourceUsageSampler
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore

    dataset_root = tmp_path / "minute"
    runtime_input = _runtime_input(_dataset(dataset_root))
    registry = _streaming_registry(tmp_path / "project", minute=True)
    _reject_parent_artifact_read_bytes(monkeypatch)
    with ResourceUsageSampler(tmp_path, interval_seconds=0.01) as sampler:
        result = _stream_attempt(tmp_path / "attempt", registry, runtime_input,
                                 dataset_root=dataset_root, output_bytes=LARGE_BYTES)
        external = ExternalArtifactStore(tmp_path / "external")
        commit = ProjectNodeRunner._commit_project_worker_output(external, result.outputs[0])
    assert result.outputs[0].path.stat().st_size == LARGE_BYTES
    assert commit.files["observations/content.bin"] == result.outputs[0].commit["content_hash"]
    assert external.verify(commit.semantic_hash) == commit
    assert sampler.measurement_status == "available"
    print({"output_bytes": LARGE_BYTES, "peak_process_tree_rss_bytes": sampler.peak_rss_bytes,
           "peak_scratch_bytes": sampler.peak_scratch_bytes, "output_identity": commit.semantic_hash})


def test_large_project_state_commits_and_resumes_without_parent_read_bytes(tmp_path, monkeypatch):
    from research_pipeline.runtime import ResourceUsageSampler
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore
    from research_pipeline.runtime.partition_checkpoint import (
        PartitionCheckpoint, PartitionCheckpointExpectation, PartitionCheckpointStore,
    )

    dataset_root = tmp_path / "minute"
    runtime_input = _runtime_input(_dataset(dataset_root))
    registry = _streaming_registry(tmp_path / "project", minute=True)
    external = ExternalArtifactStore(tmp_path / "external")
    _reject_parent_artifact_read_bytes(monkeypatch)
    with ResourceUsageSampler(tmp_path, interval_seconds=0.01) as sampler:
        first = _stream_attempt(tmp_path / "first", registry, runtime_input,
                                dataset_root=dataset_root, state_bytes=LARGE_BYTES)
        state_commit = ProjectNodeRunner._commit_project_worker_state(external, first.state)
        output_commit = ProjectNodeRunner._commit_project_worker_output(external, first.outputs[0])
        expectation = PartitionCheckpointExpectation(
            node_execution_id="1" * 64, partition_key="2023-01", input_partition_id="2" * 64,
            implementation_id=next(iter(registry.implementation_identities)), parameters_hash="3" * 64,
            fixed_clock="2026-08-25T00:00:00+08:00", root_seed=0, state_in_semantic_hash=None,
        )
        checkpoint = PartitionCheckpoint(expectation, {"observations": output_commit},
                                         state_commit, first.state.commit["schema_hash"])
        store = PartitionCheckpointStore(tmp_path / "run", "1" * 64)
        store.commit(checkpoint)
        loaded = store.load(expectation, external_store=external)
        recovered = ProjectNodeRunner._project_state_from_checkpoint(loaded, external)
        assert recovered.path.stat().st_size == LARGE_BYTES
        restored = _stream_attempt(tmp_path / "restored", registry, runtime_input, dataset_root=dataset_root,
                                    month=2, state=recovered, state_bytes=LARGE_BYTES)
        continuous = _stream_attempt(tmp_path / "continuous", registry, runtime_input, dataset_root=dataset_root,
                                      month=2, state=first.state, state_bytes=LARGE_BYTES)
        small_first = _stream_attempt(tmp_path / "small-first", registry, runtime_input, dataset_root=dataset_root)
        small_second = _stream_attempt(tmp_path / "small-second", registry, runtime_input, dataset_root=dataset_root,
                                        month=2, state=small_first.state)
    assert restored.state.commit["content_hash"] == continuous.state.commit["content_hash"]
    assert restored.outputs[0].commit["content_hash"] == continuous.outputs[0].commit["content_hash"]
    assert restored.outputs[0].commit["content_hash"] == small_second.outputs[0].commit["content_hash"]
    assert json.loads(restored.outputs[0].path.read_text())["cumulative"] == 480
    print({"state_bytes": LARGE_BYTES, "peak_process_tree_rss_bytes": sampler.peak_rss_bytes,
           "restored_output_identity": restored.outputs[0].commit["content_hash"],
           "restored_state_identity": restored.state.commit["content_hash"]})


def test_non_minute_multi_file_input_streams_in_stable_order(tmp_path, monkeypatch):
    from research_pipeline.runtime.project_node_runner import ProjectNodeRunner
    from research_pipeline.runtime.external_artifact import ExternalArtifactStore
    from research_pipeline.runtime.operator_runtime import RuntimeNodeValue

    external = ExternalArtifactStore(tmp_path / "external")
    staging = external.prepare()
    for index in (2, 0, 1):
        pq.write_table(pa.table({"value": range(index * 10_000, (index + 1) * 10_000)}),
                       staging / f"part-{index}.parquet", row_group_size=211)
    commit = external.commit(staging, artifact_name="bars", artifact_type="research.factor-observations.v1")
    registry = _streaming_registry(tmp_path / "project", minute=False)
    _reject_parent_artifact_read_bytes(monkeypatch)
    runtime_input = ProjectNodeRunner._project_input("bars", RuntimeNodeValue.external(commit), external)
    result = _stream_attempt(tmp_path / "attempt", registry, runtime_input)
    payload = json.loads(result.outputs[0].path.read_text())
    expected = hashlib.sha256()
    for value in range(30_000):
        expected.update(str(value).encode("ascii") + b",")
    assert payload["row_hash"] == expected.hexdigest()
    assert payload["rows"] == 30_000
    assert payload["max_batch"] == 113
    assert runtime_input.content == b"" and len(runtime_input.files) == 3
    assert not tuple((tmp_path / "attempt" / "inputs").rglob("*.parquet"))


def test_staging_writer_identity_is_independent_of_batch_size(tmp_path):
    from research_pipeline.runtime.project_output import ProjectOutputRoot

    table = pa.table({"value": range(30_000), "symbol": ["000001.XSHE"] * 30_000})
    hashes = []
    for batch_size in (113, 8192, 20_000):
        root = ProjectOutputRoot(tmp_path / str(batch_size))
        root.mkdir()
        commit = root.write_batches(
            port="observations", artifact_type="research.factor-observations.v1",
            relative_path="observations.parquet", schema=table.schema,
            batches=table.to_batches(max_chunksize=batch_size),
        )
        hashes.append(commit["content_hash"])
        assert pq.read_table(root / "observations.parquet").equals(table)
        assert pq.ParquetFile(root / "observations.parquet").metadata.num_row_groups == 4
    assert len(set(hashes)) == 1


def test_staging_writer_rejects_unbounded_state_chunk(tmp_path):
    from research_pipeline.runtime.project_output import MAX_PROJECT_WRITE_BYTES, ProjectOutputRoot

    root = ProjectOutputRoot(tmp_path)
    with pytest.raises(ValueError, match="project_state_chunk_bytes_exceeded"):
        root.write_state(relative_path="state.bin", schema_hash="1" * 64,
                         chunks=(b"x" * (MAX_PROJECT_WRITE_BYTES + 1),))


def test_non_minute_table_projection_and_complete_consumption_are_required(tmp_path):
    from research_pipeline.runtime.project_table_input import ProjectTableInput

    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"value": range(5)}), path)
    table = ProjectTableInput(
        port="bars", artifact_type="research.factor-observations.v1", source_identity="1" * 64,
        source_root=tmp_path.resolve(),
        files=({"relative_path": path.name, "byte_size": path.stat().st_size},),
    )
    with pytest.raises(ValueError, match="项目输入缺少列") as failure:
        next(table.iter_batches(columns=("undeclared",)))
    assert failure.value.error_code == (
        "project_table_input_projection_or_batch_invalid"
    )
    assert "可用列: ['value']" in str(failure.value)
    stream = table.iter_batches(columns=("value",), batch_size=2)
    assert next(stream).num_rows == 2
    with pytest.raises(ValueError, match="not_fully_consumed"):
        table.assert_complete()
    assert sum(batch.num_rows for batch in stream) == 3
    table.assert_complete()
