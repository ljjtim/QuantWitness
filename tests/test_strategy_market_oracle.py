"""Result 只接受现行研究结果合同。"""
import pytest

from research_pipeline.evidence.qlib_report import validate_report_request
from research_pipeline.results import ResultContractError, ResultSpec, ResultTableSpec


def table_spec(schema_id="research.lean.orders.v4", artifact_type="research.lean-simulation.v4"):
    return ResultTableSpec("output", "primary", "strategy", "simulation", artifact_type, schema_id, "output")


@pytest.mark.parametrize("schema_id", [
    "research.strategy.events.v2", "research.strategy.decisions.v1",
    "research.strategy.state.v2", "research.strategy.market.v2",
    "research.strategy.inputs.v1", "research.strategy.signal-source.v1",
    "research.simulation.orders.v1", "research.bar-tca.daily.v1",
    "research.shared-futures.context.v1", "research.minute-financial-context.execution-bars.v2",
    "research.daily-simulation.metrics.v1", "research.order-lifecycle.v1",
    "research.futures-daily-context.v1", "research.lean.orders.v1", "research.lean.orders.v3", "research.lean.metrics.v1",
])
def test_result_rejects_retired_schema_on_creation_and_loading(schema_id):
    with pytest.raises(ResultContractError, match="退役 schema"):
        table_spec(schema_id)
    payload = ResultSpec.build((table_spec(),)).to_dict()
    payload["tables"][0]["schema_id"] = schema_id
    with pytest.raises(ResultContractError, match="退役 schema"):
        ResultSpec.from_dict(payload)


@pytest.mark.parametrize("artifact_type", ["research.daily-simulation.v1", "research.shared-futures-simulation.v1", "research.lean-simulation.v1"])
def test_result_rejects_retired_artifact_type(artifact_type):
    with pytest.raises(ResultContractError, match="退役工件"):
        table_spec(artifact_type=artifact_type)


@pytest.mark.parametrize("schema_id", [
    "research.lean.orders.v4", "research.lean.intents.v4", "research.lean.daily.v4",
    "research.lean.trace.v4", "research.qlib-model-inventory.v1",
    "data.adjustment-factor-snapshot.payload.v1", "data.adjustment-factor-snapshot.payload.v2",
    "research.minute-targets.payload.v1", "project.custom-statistics.v1",
])
def test_result_preserves_current_and_project_schema(schema_id):
    spec = ResultSpec.build((table_spec(schema_id),))
    assert ResultSpec.from_dict(spec.to_dict()) == spec


@pytest.mark.parametrize("contract_version", ["qlib-portfolio-report-v1", "shared-futures-portfolio-report-v1"])
def test_report_rejects_retired_request(contract_version):
    with pytest.raises(ValueError, match="contract_version"):
        validate_report_request({"contract_version": contract_version})
