from __future__ import annotations


import pytest

from research_pipeline.domain import MinuteRuleSnapshotBundle, SessionCalendarError, SessionCalendarResolver, SessionPolicyBundle
from research_pipeline.platform.minute_reference import (
    MinuteCapabilityManifestError,
    load_minute_capability_manifest,
    load_published_minute_capability_manifest,
    require_current_minute_capability_binding,
    require_published_minute_capability_binding,
)

OLD_MANIFEST = "73a37c34c20e6cc25fd249098e396c6d676b9ee79e496755c61010d42f0cf033"


@pytest.mark.parametrize("manifest_hash", [
    OLD_MANIFEST,
    "a2d3bdebba11b28e72076a29cf9d6e10ca0650822822da387460abb62a560cf9",
    "0" * 64,
])
def test_retired_manifest_identity_is_rejected_before_resource_access(manifest_hash, monkeypatch):
    import research_pipeline.platform.minute_reference as reference
    from research_pipeline.domain.session_calendar import published_session_bundle_hash

    def unexpected_read(*args, **kwargs):
        pytest.fail("旧能力身份不得读取资源")

    monkeypatch.setattr(reference, "files", unexpected_read)
    with pytest.raises(MinuteCapabilityManifestError, match="已发布版本"):
        load_published_minute_capability_manifest(manifest_hash)
    with pytest.raises(SessionCalendarError, match="已发布的session bundle"):
        published_session_bundle_hash(manifest_hash)


def test_current_manifest_binding_is_available_and_rejects_mismatch():
    manifest = load_minute_capability_manifest()
    binding = manifest.downstream_identity("domain.minute.session_calendar")
    arguments = dict(consumer_id=binding["consumer_id"], manifest_hash=manifest.manifest_hash,
                     contract_version=binding["contract_version"], binding_hash=binding["binding_hash"])
    assert load_published_minute_capability_manifest(manifest.manifest_hash) == manifest
    assert require_published_minute_capability_binding(**arguments) == manifest
    require_current_minute_capability_binding(**arguments)
    with pytest.raises(MinuteCapabilityManifestError, match="不一致"):
        require_published_minute_capability_binding(**(arguments | {"binding_hash": "0" * 64}))


@pytest.mark.parametrize("old_hash", [OLD_MANIFEST, "a2d3bdebba11b28e72076a29cf9d6e10ca0650822822da387460abb62a560cf9"])
@pytest.mark.parametrize("kind", ["session", "rules"])
def test_bundle_parser_rejects_retired_capability_binding(old_hash, kind):
    from research_pipeline.domain import (
        MinuteRuleSnapshotError, load_session_policy_bundle, load_minute_rule_snapshot_bundle,
    )
    bundle = load_session_policy_bundle() if kind == "session" else load_minute_rule_snapshot_bundle()
    payload = bundle.to_dict()
    payload["capability_binding"]["minute_capability_manifest_hash"] = old_hash
    parser = SessionPolicyBundle if kind == "session" else MinuteRuleSnapshotBundle
    error = SessionCalendarError if kind == "session" else MinuteRuleSnapshotError
    with pytest.raises(error, match="未绑定已发布分钟能力"):
        parser.from_dict(payload)


def test_new_financial_futures_sessions_and_unsupported_defaults() -> None:
    from research_pipeline.domain import load_session_policy_bundle, load_minute_rule_snapshot_bundle
    session = load_session_policy_bundle()
    rules = load_minute_rule_snapshot_bundle()
    manifest = load_minute_capability_manifest()
    assert len(manifest.coverages) == 12
    assert session.bundle_hash == "5ce40cd58a72703878f50471be5667a84919ccea5b095de209d00445252f65d8"
    assert rules.bundle_hash == "ca1d930bc7ae6f3587aade2b8da30d3207fd978dc01f15954696aca11d7bd9dd"
    source = next(item for item in rules.sources if item.source_id == "repository.minute.session_bundle.v1")
    assert source.locator.endswith("#"+session.bundle_hash)
    resolver = SessionCalendarResolver(session)
    for instrument, count in (("IF2401.CCFX", 240), ("T2403.CCFX", 255), ("AG2412.XSGE", 555)):
        policy = next(item for item in session.policies if item.instrument.instrument_id == instrument)
        day = resolver.resolve_trading_date(policy.instrument, "2024-01-03", policy_revision=1)
        assert sum(int((item.ends_at-item.starts_at).total_seconds()/60) for item in day.segments if item.bar_eligible) == count
        assert all(rule.status == "unsupported" for rule in rules.rules if rule.instrument_id == instrument)



@pytest.mark.parametrize("instrument_id", ["AG2412.XSGE", "IF2401.CCFX", "T2403.CCFX"])
def test_published_futures_session_matches_scan_policy_reference(instrument_id: str) -> None:
    from research_pipeline.data_plane import build_minute_resample_plan
    from research_pipeline.domain import load_session_policy_bundle
    from test_minute_resampling import _scan_plan

    bundle = load_session_policy_bundle()
    policy = next(item for item in bundle.policies if item.instrument.instrument_id == instrument_id)
    scan = _scan_plan("cn_future", instrument_id, "2024-01-02T21:00:00+08:00",
                      "2024-01-05T00:00:00+08:00", "2024-01-05T00:00:00+08:00")
    plan = build_minute_resample_plan(scan, interval_minutes=1,
        session_bundle=bundle, instruments=(policy.instrument,))
    assert plan.instruments == (policy.instrument,)
    assert plan.session_policy_bundle_hash == bundle.bundle_hash
