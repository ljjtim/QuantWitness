from __future__ import annotations
from research_pipeline.data_plane import SUPPORTED_MINUTE_INTERVALS
from research_pipeline.platform.metric_contracts import build_mainline_metric_registry
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest
from research_pipeline.runtime.operator_registry import build_mainline_operator_registry

def test_public_resample_operator_has_single_canonical_definition() -> None:
    manifest = build_mainline_operator_manifest()
    matches = [item for item in manifest.definitions if item.name == 'research.bars.minute_resample' and item.version == '1.0.0']
    assert len(matches) == 1
    definition = matches[0]
    assert definition.implementation_ref.module_name == 'research_pipeline.data_plane.minute_resampling'
    assert definition.implementation_ref.symbol_name == 'execute_minute_resample'
    interval = next((item for item in definition.operator_spec.parameters if item.name == 'interval_minutes'))
    assert interval.allowed_values == SUPPORTED_MINUTE_INTERVALS == (1,)
    registry = build_mainline_operator_registry()
    binding = registry.binding(definition.name, definition.version)
    assert binding.implementation_id == definition.implementation_ref.implementation_id

def test_minute_operator_set_is_small_and_typed() -> None:
    manifest = build_mainline_operator_manifest()
    definitions = {item.name: item for item in manifest.definitions if item.name.startswith('research.') and '.intraday' in item.name}
    assert set(definitions) == {'research.features.intraday', 'research.labels.intraday', 'research.signals.intraday', 'research.targets.intraday'}
    assert definitions['research.labels.intraday'].output_schema[0].artifact_type == 'research.minute-labels.v1'
    assert definitions['research.signals.intraday'].input_schema[0].artifact_type == 'research.minute-features.v1'
    assert definitions['research.targets.intraday'].input_schema[0].artifact_type == 'research.minute-signals.v1'
    assert definitions['research.targets.intraday'].output_schema[0].artifact_type == 'research.minute-targets.v1'
    for definition in definitions.values():
        parameter_names = {item.name for item in definition.operator_spec.parameters}
        assert not parameter_names.intersection({'sql', 'python', 'path', 'expression', 'module'})
        for parameter in definition.operator_spec.parameters:
            if parameter.name == 'interval_minutes':
                assert parameter.allowed_values == (1,)

def test_minute_reference_observation_operator_and_metric_are_closed() -> None:
    manifest = build_mainline_operator_manifest()
    scan = manifest.require_operator('data.minute.scan', '1.0.0')
    observation = manifest.require_operator('research.observation.minute-bars', '1.0.0')
    assert [(item.port, item.artifact_type) for item in scan.input_schema] == [('admission', 'data.catalog-admission.v1')]
    assert scan.output_schema[0].artifact_type == 'data.minute-bars.1m.v1'
    assert [(item.port, item.artifact_type) for item in observation.input_schema] == [('bars', 'data.minute-bars.v1')]
    assert [(item.port, item.artifact_type) for item in observation.output_schema] == [('observation', 'research.minute-observation.v1')]
    assert observation.implementation_ref.module_name == 'research_pipeline.runtime.adapters.minute_data'
    assert observation.implementation_ref.symbol_name == 'execute_research_observation_minute_bars_v1'
    binding = build_mainline_operator_registry().binding(observation.name, observation.version)
    assert binding.implementation_id == observation.implementation_ref.implementation_id
    metric = build_mainline_metric_registry().require('minute.row_count@1.0.0')
    assert metric.input_artifact_type == observation.output_schema[0].artifact_type
    assert metric.result_schema_id == 'research.minute-observation.metrics.v1'

def test_minute_adjustment_operators_are_static_and_typed() -> None:
    manifest = build_mainline_operator_manifest()
    snapshot = manifest.require_operator('data.minute.adjustment_snapshot', '1.0.0')
    adjustment = manifest.require_operator('research.bars.minute_adjust', '1.0.0')
    assert snapshot.implementation_ref.implementation_id == 'data.minute.adjustment_snapshot.v1'
    assert snapshot.output_schema[0].artifact_type == 'data.adjustment-factor-snapshot.v1'
    assert [(item.port, item.artifact_type) for item in adjustment.input_schema] == [('bars', 'data.minute-bars.v1'), ('snapshot', 'data.adjustment-factor-snapshot.v1')]
    assert adjustment.implementation_ref.implementation_id == 'research.bars.minute_adjust.v1'
    registry = build_mainline_operator_registry()
    assert registry.binding(snapshot.name, snapshot.version).implementation_id == snapshot.implementation_ref.implementation_id
    assert registry.binding(adjustment.name, adjustment.version).implementation_id == adjustment.implementation_ref.implementation_id
