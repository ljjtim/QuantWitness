"""日历完整内容身份、模板隔离与公开构造器拒绝行为。"""

from copy import deepcopy
from dataclasses import replace

import pytest

from research_pipeline.domain.session_calendar import (
    PROJECT_SESSION_BUNDLE_VERSION,
    PROJECT_SESSION_POLICY_VERSION,
    SessionCalendarError,
    SessionPolicyBundle,
    load_session_policy_bundle,
)
from research_pipeline.platform.canonical import typed_canonical_hash


@pytest.fixture(scope="module")
def calendar_payload():
    payload = load_session_policy_bundle().to_dict()
    prototype = next(item for item in payload["policies"]
        if item["instrument"]["asset_class"] == "cn_stock" and item["revision"] == 1)
    policies = []
    for code in ("000001.XSHE", "000002.XSHE", "000003.XSHE"):
        policy = deepcopy(prototype)
        policy.update(contract_version=PROJECT_SESSION_POLICY_VERSION,
            available_at="2024-01-01T00:00:00+08:00", effective_from="2024-01-08",
            effective_to="2024-01-09", trading_dates=["2024-01-08", "2024-01-09"])
        policy["instrument"]["instrument_id"] = code
        policy["evidence_hashes"].append({"source_id": "project.calendar", "content_hash": "e" * 64})
        policy["evidence_hashes"].sort(key=lambda row: row["source_id"])
        policies.append(policy)
    payload.update(contract_version=PROJECT_SESSION_BUNDLE_VERSION, policies=policies)
    return _seal(payload)


def _seal(payload):
    payload = deepcopy(payload)
    payload["policies"].sort(key=lambda row: (row["policy_id"], row["revision"], row["instrument"]["instrument_id"]))
    payload["bundle_hash"] = typed_canonical_hash({key: value for key, value in payload.items() if key != "bundle_hash"})
    return payload


@pytest.mark.parametrize("field,value", [
    ("effective_from", "2024-01-07"),
    ("effective_to", "2024-01-10"),
    ("trading_dates", ["2024-01-08"]),
    ("available_at", "2023-12-31T23:59:59+08:00"),
    ("auction_bar_policy", "not_in_reference_scope"),
    ("policy_id", "project.alternate"),
    ("segments", None),
    ("evidence_hashes", None),
    ("instrument", None),
])
def test_calendar_templates_keep_every_policy_field(calendar_payload, field, value):
    payload = deepcopy(calendar_payload)
    changed = payload["policies"][1]
    if field == "segments":
        changed[field][-1]["end_time"] = "14:59:00"
    elif field == "evidence_hashes":
        changed[field][-1]["content_hash"] = "f" * 64
    elif field == "instrument":
        changed[field]["metadata_hash"] = "f" * 64
    else:
        changed[field] = value
    payload["policies"].sort(key=lambda row: (row["policy_id"], row["revision"], row["instrument"]["instrument_id"]))
    with pytest.raises(SessionCalendarError, match="bundle hash 不一致"):
        SessionPolicyBundle.from_dict(payload)
    expected = _seal(payload)
    bundle = SessionPolicyBundle.from_dict(expected)
    assert bundle.to_dict() == expected
    assert bundle._identity_hash() == typed_canonical_hash(bundle.identity_payload())
    assert bundle.bundle_hash != calendar_payload["bundle_hash"]


def test_calendar_serialization_is_independent_of_template_lifetime(calendar_payload):
    bundle = SessionPolicyBundle.from_dict(calendar_payload)
    payload = bundle.to_dict()
    payload["policies"][0]["segments"][0]["end_time"] = "10:00:00"
    assert bundle.to_dict() == calendar_payload
    assert replace(bundle).bundle_hash == calendar_payload["bundle_hash"]
    with pytest.raises(SessionCalendarError, match="bundle hash 不一致"):
        replace(bundle, bundle_hash="0" * 64)


@pytest.mark.parametrize("revision", [True, 1.0])
def test_direct_calendar_constructor_preserves_revision_type_identity(calendar_payload, revision):
    bundle = SessionPolicyBundle.from_dict(calendar_payload)
    policies = list(bundle.policies)
    policies[1] = replace(policies[1], revision=revision)
    payload = bundle.identity_payload()
    payload["policies"] = [policy.to_dict() for policy in policies]
    expected = typed_canonical_hash(payload)
    changed = replace(bundle, policies=tuple(policies), bundle_hash=expected)
    assert changed._identity_hash() == expected
    assert expected != bundle.bundle_hash

