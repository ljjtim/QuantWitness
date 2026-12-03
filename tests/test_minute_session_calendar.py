from __future__ import annotations
from synthetic_catalog_fixture import load_synthetic_compiled_catalog

from datetime import date, datetime, timedelta
import hashlib
import json
from pathlib import Path

import pytest

from research_pipeline.catalog import CompiledCatalog
from research_pipeline.domain import (
    SessionCalendarError,
    SessionCalendarResolver,
    SessionInstrumentMetadata,
    SessionPolicyBundle,
    SessionPolicyRevision,
    load_session_policy_bundle,
)
from research_pipeline.platform import typed_canonical_hash


def _bundle() -> SessionPolicyBundle:
    return load_session_policy_bundle()


def _policy(asset_class: str) -> SessionPolicyRevision:
    return next(
        item for item in _bundle().policies if item.instrument.asset_class == asset_class
    )


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _completed_bar_count(session) -> int:
    return sum(
        int((segment.ends_at - segment.starts_at) / timedelta(minutes=1))
        for segment in session.segments
        if segment.bar_eligible
    )


def _bundle_from_policies(policies: list[dict[str, object]]) -> SessionPolicyBundle:
    source = _bundle().to_dict()
    source["policies"] = sorted(
        policies,
        key=lambda item: (str(item["policy_id"]), int(item["revision"]), str(item["instrument"]["instrument_id"])),
    )
    unsigned = {key: value for key, value in source.items() if key != "bundle_hash"}
    source["bundle_hash"] = typed_canonical_hash(unsigned)
    return SessionPolicyBundle.from_dict(source)


def test_day_segments_do_not_cross_lunch_break() -> None:
    bundle = _bundle()
    policy = _policy("cn_stock")
    resolver = SessionCalendarResolver(bundle)
    session = resolver.resolve_trading_date(
        policy.instrument,
        "2024-01-02",
        policy_revision=1,
    )

    assert [item.segment_id for item in session.segments] == [
        "day_morning",
        "day_afternoon",
    ]
    assert policy.auction_bar_policy == "no_independent_auction_bar_observed"
    assert session.segment_for_completed_bar_end(
        _instant("2024-01-02T09:31:00+08:00")
    ).segment_id == "day_morning"
    assert session.segment_for_completed_bar_end(
        _instant("2024-01-02T11:30:00+08:00")
    ).segment_id == "day_morning"
    assert session.segment_for_completed_bar_end(
        _instant("2024-01-02T13:01:00+08:00")
    ).segment_id == "day_afternoon"
    with pytest.raises(SessionCalendarError, match="bar_end 没有唯一"):
        resolver.resolve_completed_bar_end(
            policy.instrument,
            _instant("2024-01-02T12:00:00+08:00"),
            policy_revision=1,
        )
    with pytest.raises(SessionCalendarError, match="bar_end 没有唯一"):
        resolver.resolve_completed_bar_end(
            policy.instrument,
            _instant("2024-01-02T09:20:00+08:00"),
            policy_revision=1,
        )
    assert _completed_bar_count(session) == 240


def test_futures_night_segment_maps_to_explicit_trading_date() -> None:
    bundle = _bundle()
    policy = _policy("cn_future")
    resolver = SessionCalendarResolver(bundle)

    previous_evening = resolver.resolve_completed_bar_end(
        policy.instrument,
        _instant("2024-01-02T21:01:00+08:00"),
        policy_revision=1,
    )
    after_midnight = resolver.resolve_completed_bar_end(
        policy.instrument,
        _instant("2024-01-03T00:01:00+08:00"),
        policy_revision=1,
    )
    next_evening = resolver.resolve_completed_bar_end(
        policy.instrument,
        _instant("2024-01-03T21:01:00+08:00"),
        policy_revision=1,
    )

    assert previous_evening.trading_date == date(2024, 1, 3)
    assert after_midnight.trading_date == date(2024, 1, 3)
    assert next_evening.trading_date == date(2024, 1, 4)
    assert previous_evening.segments[0].starts_at.date() == date(2024, 1, 2)
    assert previous_evening.segments[0].ends_at.date() == date(2024, 1, 3)
    assert _completed_bar_count(previous_evening) == 555
    assert previous_evening.session_hash != next_evening.session_hash


def test_missing_or_conflicting_policy_fails_closed() -> None:
    bundle = _bundle()
    policy = _policy("cn_stock")
    resolver = SessionCalendarResolver(bundle)
    with pytest.raises(SessionCalendarError, match="自然日兜底"):
        resolver.resolve_trading_date(
            policy.instrument,
            "2024-01-06",
            policy_revision=1,
        )
    with pytest.raises(SessionCalendarError, match="不接受 datetime"):
        resolver.resolve_trading_date(
            policy.instrument,
            datetime(2024, 1, 2, 9, 30),
            policy_revision=1,
        )
    with pytest.raises(SessionCalendarError, match="带时区时点"):
        resolver.resolve_instant(
            policy.instrument,
            datetime(2024, 1, 2, 9, 31),
            policy_revision=1,
        )
    unknown = SessionInstrumentMetadata(
        "600000.XSHG",
        "cn_stock",
        "stock",
        "XSHG",
        "a_share",
        "tradable",
        "a" * 64,
    )
    with pytest.raises(SessionCalendarError, match="没有 session policy"):
        resolver.resolve_trading_date(unknown, "2024-01-02", policy_revision=1)

    policies = [item.to_dict() for item in bundle.policies]
    conflict = policy.to_dict()
    conflict["policy_id"] = "session.cn_stock.minute.conflict.v1"
    conflicting_resolver = SessionCalendarResolver(
        _bundle_from_policies([*policies, conflict])
    )
    with pytest.raises(SessionCalendarError, match="缺失或冲突"):
        conflicting_resolver.resolve_trading_date(
            policy.instrument,
            "2024-01-02",
            policy_revision=1,
        )

    overlap = policy.to_dict()
    overlap["segments"][1]["start_time"] = "11:00:00"
    with pytest.raises(SessionCalendarError, match="不能重叠"):
        SessionPolicyRevision.from_dict(overlap)


def test_policy_revision_and_capability_binding_are_in_session_identity() -> None:
    bundle = _bundle()
    policy = _policy("cn_index")
    assert bundle.inventory_evidence_hash == (
        "7bc4c6a62f58c024bfb44c53bfd4eacd7cfdfa9a864a5fdcfac4da88caf51de9"
    )
    assert bundle.capability_binding_hash == (
        "6f968f7f47896dcf6024559b4625216312bf205cf25a2389ca8dce176cd39d3a"
    )
    original_resolver = SessionCalendarResolver(bundle)
    original = original_resolver.resolve_trading_date(
        policy.instrument,
        "2024-01-02",
        policy_revision=1,
    )
    original_hash = original.session_hash

    revision = policy.to_dict()
    revision["revision"] = 2
    revision["previous_policy_hash"] = policy.policy_hash
    revision["segments"][1]["end_time"] = "14:59:00"
    revised_policy = SessionPolicyRevision.from_dict(revision)
    revised_bundle = _bundle_from_policies(
        [*[item.to_dict() for item in bundle.policies], revised_policy.to_dict()]
    )
    resolver = SessionCalendarResolver(revised_bundle)
    reproduced = resolver.resolve_trading_date(
        policy.instrument,
        "2024-01-02",
        policy_revision=1,
    )
    changed = resolver.resolve_trading_date(
        policy.instrument,
        "2024-01-02",
        policy_revision=2,
    )
    assert reproduced.session_hash == original_hash
    assert changed.session_hash != original_hash
    assert changed.policy_hash != original.policy_hash
    assert changed.instrument_classification == (
        "cn_index",
        "index",
        "benchmark",
        "XSHG",
        "broad_market_index",
    )


def test_capability_tamper_and_wrong_classification_are_rejected() -> None:
    payload = _bundle().to_dict()
    payload["capability_binding"]["binding_hash"] = "f" * 64
    unsigned = {key: value for key, value in payload.items() if key != "bundle_hash"}
    payload["bundle_hash"] = typed_canonical_hash(unsigned)
    with pytest.raises(SessionCalendarError, match="能力 manifest"):
        SessionPolicyBundle.from_dict(payload)

    expanded = _bundle().to_dict()
    stock = next(
        item
        for item in expanded["policies"]
        if item["instrument"]["asset_class"] == "cn_stock"
    )
    stock["effective_to"] = "2024-01-06"
    stock["trading_dates"].append("2024-01-06")
    unsigned = {key: value for key, value in expanded.items() if key != "bundle_hash"}
    expanded["bundle_hash"] = typed_canonical_hash(unsigned)
    with pytest.raises(SessionCalendarError, match="覆盖不一致"):
        SessionPolicyBundle.from_dict(expanded)

    with pytest.raises(SessionCalendarError, match="不一致"):
        SessionInstrumentMetadata(
            "AG2406.XSGE",
            "cn_future",
            "stock",
            "XSGE",
            "silver",
            "tradable",
            "b" * 64,
        )


def test_reference_policy_coverage_is_explicit_and_narrow() -> None:
    bundle = _bundle()
    expected_revision_one = {
        '510300.XSHG': ('7f1247a0157e3a2d5de09629240bba2e084f712206f21993b136a2980fb78db8', '4ae13b83c5ed22359f05ec4fa9ea3bc59c5b964acbc544a44fa6440a34e185c3'),
        '511010.XSHG': ('4e340a44a3a6e5aeb6279057aebce94eae7582aa6fd228e546e45c27ebd38cdc', 'b40082e6ba82deb3eb3d3bad87a3b9c6cd035dc76157d41595f054a3a8d6a6e6'),
        'AG2406.XSGE': ('ece9164daf1e35bae86d3365a4849dd78a4f1805a958991e88fc8ae95de8bec7', '6e46864b2e384de7173e12ed23054458a12380f83970d3ca8706febbf4474e1e'),
        'AG2412.XSGE': ('03b0f14f02b86503c74b44c1c7b05539f4940dbd7e13838d8c729348fe9cf538', '1334c1df54ff15f659a91c64a4094ac895f32e5ef5900445dfb8999606d53798'),
        'IF2401.CCFX': ('1ea4f7ea63e8030085f00ccb91cd3f64ec04f19d6f4e4c9d4543d0f364e712b9', '9261a4addd9ad6e69baa5b2fd3039ca7a605ec23d01202e1967d2b5849a8f0e4'),
        'T2403.CCFX': ('07e8f9d38556f78e6bb685b8f791c1edb2ea8df99bd8ace10833c1166f4dbcf5', '01aad5e64e2534cd0caeb6f00e23df7c39ea2caf74d3d361a1fd9e4cb318d0fc'),
        '000300.XSHG': ('c7f406b03f94773cf44ab89d880dbd186deec5ec4a56d325568b7212a195cc62', 'e08d538d2a60809badc2ba9d74306c67af485fd6af535029aa73169e9adea383'),
        '000001.XSHE': ('0d26e7ccef4aa58afe61b3df9a56cd8d741426852cc618c8e590526847792688', '2ff12dd815ad480cd27b59cddd8da60c744c0bb26542a27158c4e9bb9e7aa19f'),
        '300015.XSHE': ('5c373fd39225ebff47b9c5948ee008ccdc8d72ad4c4c0ed93b640d8efd7fdddd', 'b0cab736d3e3862b305adea72a4932c27c68820ded8f1204e325e54d887c0fd9'),
        '300784.XSHE': ('3aa9d014664a9789e504e4ec6bde0e603483c1837be48f45b488c893ba91ef5b', 'e7aef3984e4e4c157698e6e32f761169d4bf8e1e652526600c4a76606c52ba26'),
        '600000.XSHG': ('e831b689438c8d052c89437d9329de1c1789d51dcdc837d4c466df0502f32662', '3784127585d02c5015c0e8ffa317c0b08d7880769172e74c6a03b74fad65ceb9'),
        '688981.XSHG': ('846fa6f6a45f09d90f9aa777c63b9e91b3942fa9b11a9cf037d36635adffabc3', '2cc5aef6233d0350308349818f1aaeede841e6a0a4a165247ab01b7d82da04a4'),
    }
    resolver = SessionCalendarResolver(bundle)
    assert {
        item.instrument.instrument_id: (
            item.policy_hash,
            resolver.resolve_trading_date(
                item.instrument,
                item.trading_dates[0],
                policy_revision=1,
            ).session_hash,
        )
        for item in bundle.policies
    } == expected_revision_one
    catalog = load_synthetic_compiled_catalog()
    catalog_session_refs = {
        dataset["minute_semantics"]["session_policy_ref"]
        for dataset in catalog.datasets.values()
        if dataset["frequency"] == "minute"
    }
    assert catalog_session_refs == {item.policy_id for item in bundle.policies}
    assert {
        (
            item.instrument.instrument_id,
            item.instrument.asset_class,
            item.effective_from.isoformat(),
            item.effective_to.isoformat(),
        )
        for item in bundle.policies
    } == {
        ("000001.XSHE", "cn_stock", "2024-01-02", "2024-01-05"),
        ("510300.XSHG", "cn_etf", "2024-01-02", "2024-01-05"),
        ("000300.XSHG", "cn_index", "2024-01-02", "2024-01-05"),
        ("AG2406.XSGE", "cn_future", "2024-01-03", "2024-01-04"),
        ("AG2412.XSGE", "cn_future", "2024-01-03", "2024-01-04"),
        ("IF2401.CCFX", "cn_future", "2024-01-03", "2024-01-04"),
        ("T2403.CCFX", "cn_future", "2024-01-03", "2024-01-04"),
        ("511010.XSHG", "cn_etf", "2024-01-02", "2024-01-05"),
        ("600000.XSHG", "cn_stock", "2024-01-02", "2024-01-05"),
        ("300015.XSHE", "cn_stock", "2024-01-02", "2024-01-05"),
        ("300784.XSHE", "cn_stock", "2024-06-07", "2024-06-07"),
        ("688981.XSHG", "cn_stock", "2024-01-02", "2024-01-05"),
    }
    assert all(item.claim_ceiling == "research_observation" for item in bundle.policies)
    assert bundle.bundle_hash == (
        "5ce40cd58a72703878f50471be5667a84919ccea5b095de209d00445252f65d8"
    )
    assert typed_canonical_hash(bundle.scope_coverage_payload()) == (
        "dad6e913b251c253efe891df167dd6e862176bfdaff95bd976f6a6f00817bfd9"
    )
    assert all(item.evidence_hashes for item in bundle.policies)


def test_reference_policy_evidence_hashes_match_repository_sources() -> None:
    project = Path(__file__).parents[2]
    expected_files = {
        "cffex.if.session.2016": (project / "research_pipeline/release/reference-policy-sources/cffex-if-session-2016.pdf", "64d578bad21b30eba5bd51c22ebea51c1bda7512d8a8df12d622408910c1f96e"),
        "cffex.t.session.2020": (project / "research_pipeline/release/reference-policy-sources/cffex-t-session-2020.pdf", "1221bd17962406d2cd659bf2c9b1d8e66a8af88b96f6e9578ca89bfc1fbeee5f"),
        "jq.a_share_calendar.v1": (
            project
            / "research_pipeline/release/reference-policy-sources/jq-a-share-calendar.py",
            "7f17e9ba65416e92568d0c9410757d180cc3b4dd1b06c0ecc53447731fb2fcc7",
        ),
        "jq.futures_calendar_store.v1": (
            project
            / "research_pipeline/release/reference-policy-sources/jq-futures-calendar-store.py",
            "265410d81d848a7c05c1534ec42eb580e3dae7b782ed55c2aa09f5ab00507d5c",
        ),
        "jqdata.futures_trade_time_guide.v1": (
            project
            / "research_pipeline/release/reference-policy-sources/jqdata-futures-trade-time-guide.md",
            "08db948126301bf605b801ed34c6e6d544264e0484c1ed1082da80012a1d6dd5",
        ),
        "minute.capability.inventory.v1": (
            project
            / "research_pipeline/src/research_pipeline/platform/minute_capabilities/minute_inventory.v3.json",
            "7bc4c6a62f58c024bfb44c53bfd4eacd7cfdfa9a864a5fdcfac4da88caf51de9",
        ),
    }
    for source_id, (path, expected_hash) in expected_files.items():
        assert hashlib.sha256(path.read_bytes()).hexdigest() == expected_hash, source_id

    bundle_evidence: dict[str, set[str]] = {}
    for policy in _bundle().policies:
        for source_id, content_hash in policy.evidence_hashes:
            bundle_evidence.setdefault(source_id, set()).add(content_hash)
    for source_id, (_, expected_hash) in expected_files.items():
        assert bundle_evidence[source_id] == {expected_hash}

    manifest_path = (
        project
        / "research_pipeline/src/research_pipeline/platform/minute_capabilities/minute_capability_manifest.v3.json"
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["manifest_hash"] == (
        "5f8e1e55f75d53d73a62018612050f4c4434e03c1174c60dc3b1c9cd3c69e838"
    )
    assert bundle_evidence["minute.capability.manifest.v1"] == {
        manifest["manifest_hash"]
    }
    capability_instruments = {
        item["instrument"]["instrument_id"]: typed_canonical_hash(item["instrument"])
        for item in manifest["coverages"]
    }
    assert capability_instruments == {
        item.instrument.instrument_id: item.instrument.metadata_hash
        for item in _bundle().policies
    }


def test_halt_day_session_is_complete_and_cannot_expand_to_other_dates() -> None:
    bundle = _bundle()
    policy = next(item for item in bundle.policies if item.instrument.instrument_id == "300784.XSHE")
    resolver = SessionCalendarResolver(bundle)
    session = resolver.resolve_trading_date(policy.instrument, "2024-06-07", policy_revision=1)
    assert _completed_bar_count(session) == 240
    assert [(item.starts_at.isoformat(), item.ends_at.isoformat()) for item in session.segments] == [
        ("2024-06-07T09:30:00+08:00", "2024-06-07T11:30:00+08:00"),
        ("2024-06-07T13:00:00+08:00", "2024-06-07T15:00:00+08:00"),
    ]
    for trading_date in ("2024-06-06", "2024-06-11"):
        with pytest.raises(SessionCalendarError):
            resolver.resolve_trading_date(policy.instrument, trading_date, policy_revision=1)


@pytest.mark.parametrize("method,instant", [
    ("resolve_completed_bar_end", "2024-01-02T09:31:00+08:00"),
    ("resolve_instant", "2024-01-02T10:00:00+08:00"),
])
def test_instant_lookup_only_builds_candidate_dates(monkeypatch, method, instant):
    from dataclasses import replace
    policy = _policy("cn_stock")
    start = date(2020, 1, 1)
    dates = tuple(start + timedelta(days=offset) for offset in range(365 * 6))
    policy = replace(policy, effective_from=dates[0], effective_to=dates[-1], trading_dates=dates)
    from types import SimpleNamespace
    bundle = SimpleNamespace(policies=(policy,), capability_binding_hash=_bundle().capability_binding_hash)
    calls = []
    original = SessionPolicyRevision.build_session
    def tracked(self, trading_date, **kwargs):
        calls.append(trading_date)
        return original(self, trading_date, **kwargs)
    monkeypatch.setattr(SessionPolicyRevision, "build_session", tracked)
    result = getattr(SessionCalendarResolver(bundle), method)(
        policy.instrument, _instant(instant), policy_revision=1)
    assert result.trading_date == date(2024, 1, 2)
    assert calls == [date(2024, 1, 2)]


@pytest.mark.parametrize("asset_class,instant,valid", [
    ("cn_stock", "2024-01-02T09:30:00+08:00", False),
    ("cn_stock", "2024-01-02T09:31:00+08:00", True),
    ("cn_stock", "2024-01-02T11:30:00+08:00", True),
    ("cn_stock", "2024-01-02T12:00:00+08:00", False),
    ("cn_stock", "2024-01-02T15:01:00+08:00", False),
    ("cn_future", "2024-01-02T21:01:00+08:00", True),
    ("cn_future", "2024-01-03T00:01:00+08:00", True),
])
def test_completed_bar_segments_preserve_session_scope_without_identity(monkeypatch, asset_class, instant, valid):
    bundle = _bundle()
    policy = next(item for item in bundle.policies if item.instrument.asset_class == asset_class)
    resolver = SessionCalendarResolver(bundle)
    at = _instant(instant)
    if not valid:
        for method in (resolver.resolve_completed_bar_end, resolver.resolve_completed_bar_segments):
            with pytest.raises(SessionCalendarError, match="唯一可聚合 session"):
                method(policy.instrument, at, policy_revision=1)
        return
    expected = resolver.resolve_completed_bar_end(policy.instrument, at, policy_revision=1)
    def unused(*args, **kwargs):
        raise AssertionError("只解析时段不应构造完整会话或政策摘要")
    monkeypatch.setattr(SessionPolicyRevision, "build_session", unused)
    monkeypatch.setattr(SessionPolicyRevision, "policy_hash", property(unused))
    selected, trading_date, segments = resolver.resolve_completed_bar_segments(
        policy.instrument, at, policy_revision=1)
    assert selected is policy
    assert trading_date == expected.trading_date
    assert segments == expected.segments
