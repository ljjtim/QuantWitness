"""正式执行反馈只表示完成状态，不包含独立公式结论。"""
from types import SimpleNamespace

import pytest
from quantwitness_rdagent.feedback import acceptable, project_feedback


@pytest.mark.parametrize("command,execution,result,expected", [
    ("succeeded", "succeeded", "result", True),
    ("failed", "succeeded", "result", False),
    ("succeeded", "failed", None, False),
    ("succeeded", "succeeded", None, False),
])
def test_candidate_requires_completed_execution_and_result(command, execution, result, expected):
    assert acceptable({"command_status": command, "execution_status": execution, "result_ref": result}) is expected


def test_feedback_preserves_development_scope_and_excludes_unrequested_metrics():
    request = SimpleNamespace(payload={"request_id": "formula", "development_scope": {"role": "development"}})
    evidence = {"bundle_ref": "bundle", "execution_ref": "execution", "command_status": "succeeded",
        "execution_status": "succeeded", "claim_level": "research_observation", "diagnostics": [],
        "result_ref": "result", "holdout_metric": 999}
    feedback = project_feedback(request, "candidate", evidence)
    assert feedback["evaluation_scope"] == {"role": "development"}
    assert feedback["allowed_metrics"] == {}
    assert "holdout_metric" not in feedback
    assert acceptable(feedback)
