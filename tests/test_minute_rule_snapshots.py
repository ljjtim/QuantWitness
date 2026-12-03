from __future__ import annotations

from datetime import date, datetime

import pytest

from research_pipeline.domain import (
    MinuteRuleResolver,
    MinuteRuleSnapshot,
    MinuteRuleSnapshotBundle,
    MinuteRuleSnapshotError,
    load_minute_rule_snapshot_bundle,
)
from research_pipeline.platform import typed_canonical_hash


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _rebundle(payload: dict[str, object]) -> MinuteRuleSnapshotBundle:
    unsigned = {key: value for key, value in payload.items() if key != "bundle_hash"}
    payload["bundle_hash"] = typed_canonical_hash(unsigned)
    return MinuteRuleSnapshotBundle.from_dict(payload)


def test_new_bundle_calculates_identity_once_after_validation(monkeypatch):
    from dataclasses import replace

    original = load_minute_rule_snapshot_bundle()
    calculate = MinuteRuleSnapshotBundle._identity_hash
    calls = []

    def counted(self):
        calls.append(self.bundle_id)
        return calculate(self)

    monkeypatch.setattr(MinuteRuleSnapshotBundle, '_identity_hash', counted)
    built = replace(original, bundle_hash=None)
    assert built.to_dict() == original.to_dict()
    assert len(calls) == 1
    assert MinuteRuleSnapshotBundle.from_dict(built.to_dict()) == built
    assert len(calls) == 2
    with pytest.raises(MinuteRuleSnapshotError, match='hash'):
        replace(built, bundle_id='changed')
    with pytest.raises(MinuteRuleSnapshotError, match='覆盖'):
        replace(built, bundle_hash=None, rules=())


@pytest.mark.parametrize('identity', [None, '', '0' * 64])
def test_serialized_bundle_requires_existing_correct_identity(identity):
    payload = load_minute_rule_snapshot_bundle().to_dict()
    payload['bundle_hash'] = identity
    with pytest.raises(MinuteRuleSnapshotError, match='bundle_hash|bundle hash'):
        MinuteRuleSnapshotBundle.from_dict(payload)


def test_effective_index_preserves_complete_candidates_at_interval_boundaries():
    from dataclasses import replace
    from datetime import timedelta
    from types import SimpleNamespace

    bundle = load_minute_rule_snapshot_bundle()
    original = next(rule for rule in bundle.rules if rule.status == "supported")
    first = date(2024, 1, 2)
    spans = [(0, 0), (1, 1), (3, 7), (3, 7), (5, 9), (12, 12)]
    rules = tuple(replace(original, revision=index + 1,
        effective_from=first + timedelta(days=start), effective_to=first + timedelta(days=end),
        available_at=_instant(f"2024-01-02T{9 + index:02d}:30:00+08:00"))
        for index, (start, end) in enumerate(spans))
    resolver = MinuteRuleResolver(SimpleNamespace(sources=bundle.sources, rules=rules))
    args = dict(rule_id=original.rule_id, instrument_id=original.instrument_id)
    for offset in range(-1, 15):
        day = first + timedelta(days=offset)
        expected = tuple(rule for rule in rules if rule.effective_from <= day <= rule.effective_to)
        assert resolver.candidates(**args, effective_on=day) == expected
    assert resolver.rule_ids(instrument_id=original.instrument_id) == (original.rule_id,)
    assert resolver.available_times(instrument_id=original.instrument_id,
        effective_on=first + timedelta(days=5), start=rules[2].available_at,
        end=rules[4].available_at) == (rules[3].available_at, rules[4].available_at)
    with pytest.raises(MinuteRuleSnapshotError, match="missing_or_conflicting"):
        resolver.resolve(**args, effective_on=first + timedelta(days=5), as_of=rules[4].available_at)


def test_effective_index_does_not_rescan_year_for_each_day(monkeypatch):
    from dataclasses import replace
    from datetime import timedelta
    from types import SimpleNamespace

    bundle = load_minute_rule_snapshot_bundle()
    original = next(rule for rule in bundle.rules if rule.status == "supported")
    first = date(2024, 1, 2)
    rules = tuple(replace(original, revision=index + 1,
        effective_from=first + timedelta(days=index), effective_to=first + timedelta(days=index))
        for index in range(241))
    resolver = MinuteRuleResolver(SimpleNamespace(sources=bundle.sources, rules=rules))
    getattribute = MinuteRuleSnapshot.__getattribute__
    accesses = 0

    def counted(self, name):
        nonlocal accesses
        if name in {"effective_from", "effective_to"}:
            accesses += 1
        return getattribute(self, name)

    monkeypatch.setattr(MinuteRuleSnapshot, "__getattribute__", counted)
    for index, rule in enumerate(rules):
        assert resolver.candidates(rule_id=original.rule_id, instrument_id=original.instrument_id,
            effective_on=first + timedelta(days=index)) == (rule,)
    assert accesses == 2 * len(rules)


def test_rule_snapshot_separates_effective_and_available_time() -> None:
    bundle = load_minute_rule_snapshot_bundle()
    resolver = MinuteRuleResolver(bundle)
    rule = next(
        item for item in bundle.rules
        if item.rule_id == "rule.cn_stock.lot_size.v1"
    )

    assert rule.effective_from == date(2024, 1, 2)
    assert rule.available_at == _instant("2023-02-18T00:00:00+08:00")
    with pytest.raises(MinuteRuleSnapshotError, match="unavailable_at_decision"):
        resolver.resolve(
            rule_id=rule.rule_id,
            instrument_id=rule.instrument_id,
            effective_on=date(2024, 1, 2),
            as_of=_instant("2023-02-16T23:59:59+08:00"),
        )
    binding = resolver.resolve(
        rule_id=rule.rule_id,
        instrument_id=rule.instrument_id,
        effective_on=date(2024, 1, 2),
        as_of=_instant("2024-01-02T09:31:00+08:00"),
    )
    assert dict(binding.rule.parameters)["buy_lot_shares"] == 100
    assert binding.identity_hash != binding.rule.snapshot_hash


def test_missing_or_future_rule_fails_closed() -> None:
    resolver = MinuteRuleResolver(load_minute_rule_snapshot_bundle())
    margin = resolver.resolve(
        rule_id="rule.cn_futures.margin.v1",
        instrument_id="AG2406.XSGE",
        effective_on=date(2024, 1, 3),
        as_of=_instant("2024-01-03T09:00:00+08:00"),
    )
    assert dict(margin.rule.parameters)["speculative_initial_margin_ppm"] == 90_000
    with pytest.raises(MinuteRuleSnapshotError, match="unavailable_at_decision"):
        resolver.resolve(
            rule_id="rule.cn_futures.settlement.v1",
            instrument_id="AG2406.XSGE",
            effective_on=date(2024, 1, 3),
            as_of=_instant("2024-01-03T15:00:59+08:00"),
        )
    with pytest.raises(MinuteRuleSnapshotError, match="missing_or_conflicting"):
        resolver.resolve(
            rule_id="rule.cn_futures.current_default.v1",
            instrument_id="AG2406.XSGE",
            effective_on=date(2024, 1, 3),
            as_of=_instant("2024-01-03T09:00:00+08:00"),
        )
    with pytest.raises(MinuteRuleSnapshotError, match="unavailable_at_decision"):
        resolver.resolve(
            rule_id="rule.cn_futures.actual_contract_mapping.v1",
            instrument_id="AG2406.XSGE",
            effective_on=date(2024, 1, 3),
            as_of=_instant("2024-01-02T21:00:59+08:00"),
        )


def test_continuous_contract_mapping_is_pit() -> None:
    resolver = MinuteRuleResolver(load_minute_rule_snapshot_bundle())
    assert resolver.resolve_actual_contract(
        requested_id="AG2406.XSGE",
        effective_on=date(2024, 1, 3),
        as_of=_instant("2024-01-02T21:01:00+08:00"),
    ) == "AG2406.XSGE"
    with pytest.raises(MinuteRuleSnapshotError, match="missing_or_conflicting"):
        resolver.resolve_actual_contract(
            requested_id="AG9999.XSGE",
            effective_on=date(2024, 1, 3),
            as_of=_instant("2024-01-02T21:01:00+08:00"),
        )


def test_rule_snapshot_hash_covers_value_times_and_sources() -> None:
    bundle = load_minute_rule_snapshot_bundle()
    original = next(item for item in bundle.rules if item.rule_id == "rule.cn_futures.price_tick.v1")
    base = original.to_dict()
    changed_hashes = set()
    for field, value in (
        ("parameters", {"price_tick": 2, "quote_unit": "CNY/kg"}),
        ("effective_from", "2024-01-02"),
        ("available_at", "2023-03-31T00:00:00+08:00"),
        ("source_ids", ["scope.minute.reference.v2"]),
    ):
        mutated = dict(base)
        mutated[field] = value
        changed_hashes.add(MinuteRuleSnapshot.from_dict(mutated).snapshot_hash)
    assert len(changed_hashes) == 4
    assert original.snapshot_hash not in changed_hashes


def test_instrument_rule_matrix_is_scope_bound_and_enters_execution_identity() -> None:
    bundle = load_minute_rule_snapshot_bundle()
    assert len(bundle.rules) == 105
    assert {item.status for item in bundle.rules} == {"supported", "unsupported"}
    assert all(item.source_ids or item.unsupported_reason for item in bundle.rules)
    from research_pipeline.platform import load_minute_capability_manifest
    scope = load_minute_capability_manifest()
    expected_by_instrument = {
        item.instrument.instrument_id: set(item.required_rule_ids)
        for item in scope.coverages
    }
    scope_instruments = {
        item.instrument.instrument_id: item.instrument.identity_hash
        for item in scope.coverages
    }
    actual_by_instrument = {
        instrument_id: {item.rule_id for item in bundle.rules if item.instrument_id == instrument_id}
        for instrument_id in expected_by_instrument
    }
    assert actual_by_instrument == expected_by_instrument
    assert {item.instrument_id: item.metadata_hash for item in bundle.instruments} == scope_instruments
    execution_identity = typed_canonical_hash({
        "rule_snapshot_hash": bundle.bundle_hash,
        "fixed_clock": "2024-01-05T15:00:00+08:00",
        "root_seed": 7,
    })
    assert execution_identity != typed_canonical_hash({
        "rule_snapshot_hash": "0" * 64,
        "fixed_clock": "2024-01-05T15:00:00+08:00",
        "root_seed": 7,
    })

    expanded = bundle.to_dict()
    extra = dict(expanded["rules"][0])
    extra["instrument_id"] = "600001.XSHG"
    expanded["rules"].append(extra)
    expanded["rules"] = sorted(
        expanded["rules"],
        key=lambda item: (item["instrument_id"], item["rule_id"], item["revision"]),
    )
    with pytest.raises(MinuteRuleSnapshotError, match="classification"):
        _rebundle(expanded)

    invalid_classification = bundle.to_dict()
    invalid_classification["instruments"][0]["instrument_class"] = "future_contract"
    with pytest.raises(MinuteRuleSnapshotError, match="classification 无效"):
        _rebundle(invalid_classification)


def test_rule_source_change_alters_bundle_and_requires_new_release_anchor() -> None:
    bundle = load_minute_rule_snapshot_bundle()
    payload = bundle.to_dict()
    payload["sources"][0]["locator"] += "?revision=changed"
    changed = _rebundle(payload)
    assert changed.bundle_hash != bundle.bundle_hash
    assert changed.sources[0].source_hash != bundle.sources[0].source_hash

    tampered = bundle.to_dict()
    repository_source = next(
        item for item in tampered["sources"]
        if item["source_id"] == "repository.minute.session_bundle.v1"
    )
    repository_source["locator"] = repository_source["locator"].rsplit("#", 1)[0] + "#" + "f" * 64
    with pytest.raises(MinuteRuleSnapshotError, match="已发布摘要"):
        _rebundle(tampered)

    path = __import__("pathlib").Path(__file__).parents[1] / "src/research_pipeline/domain/rule_snapshots/minute_reference_rules.v6.json"
    with pytest.raises(MinuteRuleSnapshotError, match="预期发布锚点"):
        load_minute_rule_snapshot_bundle(path, expected_bundle_hash="f" * 64)


def test_etf_reference_window_rules_are_unique_and_visible_before_decision() -> None:
    resolver = MinuteRuleResolver(load_minute_rule_snapshot_bundle())
    expected_limits = {
        date(2024, 1, 2): (3499, 3849, 3149, "2023-12-29T15:00:00+08:00"),
        date(2024, 1, 3): (3453, 3798, 3108, "2024-01-02T15:00:00+08:00"),
        date(2024, 1, 4): (3443, 3787, 3099, "2024-01-03T15:00:00+08:00"),
        date(2024, 1, 5): (3413, 3754, 3072, "2024-01-04T15:00:00+08:00"),
    }
    for session, (previous, high, low, available) in expected_limits.items():
        binding = resolver.resolve(
            rule_id="rule.cn_fund.price_limit.v1",
            instrument_id="510300.XSHG",
            effective_on=session,
            as_of=_instant(f"{session.isoformat()}T09:31:00+08:00"),
        )
        parameters = dict(binding.rule.parameters)
        assert (
            parameters["reference_previous_close_units"],
            parameters["high_limit_units"],
            parameters["low_limit_units"],
            parameters["reference_price_available_at"],
        ) == (previous, high, low, available)
        assert parameters["price_scale"] == 3
        assert parameters["price_limit_ratio_ppm"] == 100_000

    lifecycle = resolver.resolve(
        rule_id="rule.cn_fund.instrument_lifecycle.v1",
        instrument_id="510300.XSHG",
        effective_on=date(2024, 1, 2),
        as_of=_instant("2024-01-02T09:31:00+08:00"),
    )
    settlement = resolver.resolve(
        rule_id="rule.cn_fund.settlement.v1",
        instrument_id="510300.XSHG",
        effective_on=date(2024, 1, 2),
        as_of=_instant("2024-01-02T09:31:00+08:00"),
    )
    costs = resolver.resolve(
        rule_id="rule.cn_fund.trading_fee.v1",
        instrument_id="510300.XSHG",
        effective_on=date(2024, 1, 2),
        as_of=_instant("2024-01-02T09:31:00+08:00"),
    )
    assert dict(lifecycle.rule.parameters) == {
        "delisted_date": "2200-01-01",
        "listed_date": "2012-05-28",
        "product_class": "equity_etf",
    }
    assert dict(settlement.rule.parameters) == {"settlement_days": 1}
    assert dict(costs.rule.parameters) == {
        "commission_ppm": 300,
        "cost_model_scope": "research_assumption",
        "min_commission_units": 5000,
        "sell_tax_ppm": 0,
        "transfer_fee_ppm": 0,
    }


def test_ag2406_day_specific_rules_are_visible_only_at_their_event_times() -> None:
    resolver = MinuteRuleResolver(load_minute_rule_snapshot_bundle())
    expected = {
        date(2024, 1, 3): (603_000, 645_200, 560_700),
        date(2024, 1, 4): (602_100, 644_200, 559_900),
    }
    for session, (previous, high, low) in expected.items():
        price_rule = resolver.resolve(
            rule_id="rule.cn_futures.price_limit.v1",
            instrument_id="AG2406.XSGE",
            effective_on=session,
            as_of=_instant(f"{session.isoformat()}T09:00:00+08:00"),
        )
        parameters = dict(price_rule.rule.parameters)
        assert (
            parameters["reference_previous_settlement_units"],
            parameters["high_limit_units"],
            parameters["low_limit_units"],
        ) == (previous, high, low)
        assert parameters["price_limit_ratio_ppm"] == 70_000
        assert parameters["limit_rounding"] == "floor_to_price_tick"

        fee = resolver.resolve(
            rule_id="rule.cn_futures.fee_schedule.v1",
            instrument_id="AG2406.XSGE",
            effective_on=session,
            as_of=_instant(f"{session.isoformat()}T09:00:00+08:00"),
        )
        assert dict(fee.rule.parameters)["open_fee_ppm"] == 50
        with pytest.raises(MinuteRuleSnapshotError, match="unavailable_at_decision"):
            resolver.resolve(
                rule_id="rule.cn_futures.settlement.v1",
                instrument_id="AG2406.XSGE",
                effective_on=session,
                as_of=_instant(f"{session.isoformat()}T15:00:59+08:00"),
            )
        settlement = resolver.resolve(
            rule_id="rule.cn_futures.settlement.v1",
            instrument_id="AG2406.XSGE",
            effective_on=session,
            as_of=_instant(f"{session.isoformat()}T15:01:00+08:00"),
        )
        assert dict(settlement.rule.parameters)["settlement_price_units"] in {
            602_100,
            590_000,
        }


def test_source_identity_changes_with_replaced_publication_facts() -> None:
    from dataclasses import replace
    from research_pipeline.domain import load_minute_rule_snapshot_bundle
    from research_pipeline.platform import typed_canonical_hash

    source = load_minute_rule_snapshot_bundle().sources[0]
    expected = typed_canonical_hash(source.to_dict())
    assert source.source_hash == expected
    assert source.source_hash == expected
    changed = replace(source, locator=source.locator + "#revision")
    assert changed.source_hash == typed_canonical_hash(changed.to_dict())
    assert changed.source_hash != expected
    assert type(source).from_dict(source.to_dict()).source_hash == expected


def test_scalar_snapshot_identity_is_reused_but_nested_parameters_remain_live(monkeypatch):
    from dataclasses import replace
    import research_pipeline.domain.minute_rule_snapshots as module
    original = next(rule for rule in load_minute_rule_snapshot_bundle().rules if rule.status == "supported")
    rule = replace(original, parameters=(("price_scale", 2),))
    expected = typed_canonical_hash(rule.to_dict())
    calls = []
    real_hash = module.typed_canonical_hash
    real_bytes = module.MinuteRuleSnapshot._scalar_identity_bytes
    def counted(value):
        calls.append(value)
        return real_bytes(value)
    monkeypatch.setattr(module.MinuteRuleSnapshot, "_scalar_identity_bytes", counted)
    assert rule.snapshot_hash == expected
    first_calls = len(calls)
    assert first_calls > 0
    assert rule.snapshot_hash == expected
    assert len(calls) == first_calls
    nested = {"values": [1]}
    rule = replace(original, parameters=(("nested", nested),))
    first = rule.snapshot_hash
    nested["values"].append(2)
    assert rule.snapshot_hash != first
    assert rule.snapshot_hash == real_hash(rule.to_dict())


@pytest.mark.parametrize("parameters", [
    (("a", None), ("b", True), ("c", 1), ("d", 1.0)),
    (("a", '中文"\\\n'), ("b", 2**100), ("c", -0.0)),
    (("a", False), ("b", -123), ("c", 0.1)),
    (),
])
def test_snapshot_and_binding_keep_exact_canonical_bytes(parameters, monkeypatch) -> None:
    from dataclasses import replace
    import hashlib
    import research_pipeline.domain.minute_rule_snapshots as module
    from research_pipeline.domain import MinuteRuleBinding
    from research_pipeline.platform.canonical import typed_canonical_bytes

    original = next(rule for rule in load_minute_rule_snapshot_bundle().rules if rule.status == "supported")
    captured = []
    real_sha256 = hashlib.sha256
    def capture(value=b""):
        captured.append(value)
        return real_sha256(value)
    monkeypatch.setattr(module.hashlib, "sha256", capture)
    rule = replace(original, instrument_id='测试"证券\\', parameters=parameters)
    expected_bytes = typed_canonical_bytes(rule.to_dict())
    assert rule.snapshot_hash == real_sha256(expected_bytes).hexdigest()
    assert captured[-1] == expected_bytes
    binding = MinuteRuleBinding(rule, (("来源", "a" * 64),), original.available_at)
    expected_binding = typed_canonical_bytes({
        "snapshot_hash": rule.snapshot_hash, "source_hashes": dict(binding.source_hashes),
    })
    assert binding.identity_hash == real_sha256(expected_binding).hexdigest()
    assert captured[-1] == expected_binding


def test_parameter_encoding_distinguishes_types_and_float_signed_zero() -> None:
    from dataclasses import replace

    original = next(rule for rule in load_minute_rule_snapshot_bundle().rules if rule.status == "supported")
    hashes = []
    for value in (True, 1, 1.0, False, 0, 0.0, -0.0):
        rule = replace(original, parameters=(("value", value),))
        assert rule.snapshot_hash == typed_canonical_hash(rule.to_dict())
        hashes.append(rule.snapshot_hash)
    assert len(set(hashes)) == len(hashes)


def test_binding_identity_tracks_nested_parameter_changes() -> None:
    from dataclasses import replace
    from research_pipeline.domain import MinuteRuleBinding

    original = next(rule for rule in load_minute_rule_snapshot_bundle().rules if rule.status == "supported")
    nested = {"values": [1]}
    rule = replace(original, parameters=(("nested", nested),))
    binding = MinuteRuleBinding(rule, (("source", "b" * 64),), rule.available_at)
    before = binding.identity_hash
    nested["values"].append(2)
    expected = typed_canonical_hash({
        "snapshot_hash": typed_canonical_hash(rule.to_dict()),
        "source_hashes": dict(binding.source_hashes),
    })
    assert binding.identity_hash == expected != before


def test_resolver_preserves_pit_selection_for_out_of_order_decisions() -> None:
    from dataclasses import replace
    from types import SimpleNamespace

    bundle = load_minute_rule_snapshot_bundle()
    original = next(rule for rule in bundle.rules if rule.status == "supported")
    start = _instant("2024-01-02T09:30:00+08:00")
    revised = _instant("2024-01-02T10:00:00+08:00")
    first = replace(original, effective_from=date(2024, 1, 2), effective_to=date(2024, 1, 2), available_at=start)
    second = replace(first, revision=first.revision + 1, available_at=revised)
    resolver = MinuteRuleResolver(SimpleNamespace(sources=bundle.sources, rules=(first, second)))
    for observed, expected in ((revised, second), (start, first), (revised, second)):
        actual = resolver.resolve(rule_id=first.rule_id, instrument_id=first.instrument_id,
                                  effective_on=first.effective_from, as_of=observed)
        assert actual.rule is expected
        assert actual.decision_at == observed
        assert actual.identity_hash == typed_canonical_hash({
            "snapshot_hash": typed_canonical_hash(expected.to_dict()),
            "source_hashes": dict(actual.source_hashes),
        })
    with pytest.raises(MinuteRuleSnapshotError, match="unavailable_at_decision"):
        resolver.resolve(rule_id=first.rule_id, instrument_id=first.instrument_id,
                         effective_on=first.effective_from,
                         as_of=_instant("2024-01-02T09:29:59+08:00"))
    with pytest.raises(MinuteRuleSnapshotError, match="missing_or_conflicting"):
        resolver.resolve(rule_id=first.rule_id, instrument_id=first.instrument_id,
                         effective_on=date(2024, 1, 3), as_of=revised)


def test_resolver_rejects_visible_overlapping_intervals_and_unsupported_revision() -> None:
    from dataclasses import replace
    from types import SimpleNamespace

    bundle = load_minute_rule_snapshot_bundle()
    original = next(rule for rule in bundle.rules if rule.status == "supported")
    start = _instant("2024-01-02T09:30:00+08:00")
    later = _instant("2024-01-02T10:00:00+08:00")
    first = replace(original, effective_from=date(2024, 1, 2), effective_to=date(2024, 1, 2), available_at=start)
    overlap = replace(first, revision=first.revision + 1, effective_to=date(2024, 1, 3), available_at=later)
    resolver = MinuteRuleResolver(SimpleNamespace(sources=bundle.sources, rules=(first, overlap)))
    args = dict(rule_id=first.rule_id, instrument_id=first.instrument_id, effective_on=first.effective_from)
    assert resolver.resolve(**args, as_of=start).rule is first
    with pytest.raises(MinuteRuleSnapshotError, match="missing_or_conflicting"):
        resolver.resolve(**args, as_of=later)
    unsupported = replace(first, revision=first.revision + 1, status="unsupported",
                          available_at=None, parameters=(), unsupported_reason="not_supported")
    resolver = MinuteRuleResolver(SimpleNamespace(sources=bundle.sources, rules=(first, unsupported)))
    with pytest.raises(MinuteRuleSnapshotError, match="rule_snapshot_unsupported:not_supported"):
        resolver.resolve(**args, as_of=start)


def _project_rule_bundle_payload() -> dict[str, object]:
    from research_pipeline.domain.minute_rule_snapshots import PROJECT_RULE_BUNDLE_VERSION

    payload = load_minute_rule_snapshot_bundle().to_dict()
    payload["contract_version"] = PROJECT_RULE_BUNDLE_VERSION
    payload["instruments"] = [item for item in payload["instruments"] if item["asset_class"] == "cn_stock"]
    instrument_ids = {item["instrument_id"] for item in payload["instruments"]}
    payload["rules"] = [item for item in payload["rules"] if item["instrument_id"] in instrument_ids]
    return payload


@pytest.mark.parametrize("project_scope", [False, True])
def test_bundle_identity_keeps_complete_canonical_bytes(project_scope, monkeypatch) -> None:
    import research_pipeline.domain.minute_rule_snapshots as module
    from research_pipeline.platform.canonical import typed_canonical_bytes

    payload = _project_rule_bundle_payload() if project_scope else load_minute_rule_snapshot_bundle().to_dict()
    bundle = _rebundle(payload)
    expected = typed_canonical_bytes(bundle.identity_payload())
    real_sha256 = module.hashlib.sha256
    captured = []

    class CaptureDigest:
        def __init__(self, value=b""):
            self.parts = [value]

        def update(self, value):
            self.parts.append(value)

        def hexdigest(self):
            encoded = b"".join(self.parts)
            captured.append(encoded)
            return real_sha256(encoded).hexdigest()

    monkeypatch.setattr(module.hashlib, "sha256", CaptureDigest)
    assert bundle._identity_hash() == real_sha256(expected).hexdigest()
    assert captured == [expected]


@pytest.mark.parametrize("value", [
    None, True, 1, 1.0, False, 0, 0.0, -0.0,
    '中文\"\\\n规则',
    {"嵌套": [1, True, -0.0, {"value": "内容"}]},
    (1, {"tuple": [2]}),
])
def test_bundle_identity_matches_codec_and_rejects_stale_hash(value) -> None:
    payload = _project_rule_bundle_payload()
    rule = next(item for item in payload["rules"] if item["status"] == "supported")
    rule["parameters"] = {"value": value}
    bundle = _rebundle(payload)
    assert bundle._identity_hash() == typed_canonical_hash(bundle.identity_payload())
    rule["parameters"]["value"] = "修改后"
    with pytest.raises(MinuteRuleSnapshotError, match="bundle hash 不一致"):
        MinuteRuleSnapshotBundle.from_dict(payload)


def test_bundle_identity_tracks_nested_mutation_and_signed_zero_types() -> None:
    hashes = []
    for value in (True, 1, 1.0, False, 0, 0.0, -0.0):
        payload = _project_rule_bundle_payload()
        rule = next(item for item in payload["rules"] if item["status"] == "supported")
        rule["parameters"] = {"value": value}
        hashes.append(_rebundle(payload).bundle_hash)
    assert len(set(hashes)) == len(hashes)

    payload = _project_rule_bundle_payload()
    nested = {"values": [1]}
    rule = next(item for item in payload["rules"] if item["status"] == "supported")
    rule["parameters"] = {"nested": nested}
    bundle = _rebundle(payload)
    original_hash = bundle._identity_hash()
    nested["values"].append(2)
    assert bundle._identity_hash() == typed_canonical_hash(bundle.identity_payload()) != original_hash
    with pytest.raises(MinuteRuleSnapshotError, match="bundle hash 不一致"):
        bundle.__post_init__()
    with pytest.raises(MinuteRuleSnapshotError, match="bundle hash 不一致"):
        MinuteRuleSnapshotBundle.from_dict(bundle.to_dict())


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"), object(), {1: "非法键"}, {1, 2}])
def test_bundle_identity_rejects_illegal_canonical_parameters(value) -> None:
    from research_pipeline.platform.errors import CanonicalEncodingError

    payload = _project_rule_bundle_payload()
    rule = next(item for item in payload["rules"] if item["status"] == "supported")
    rule["parameters"] = {"value": value}
    with pytest.raises(CanonicalEncodingError):
        MinuteRuleSnapshotBundle.from_dict(payload)


@pytest.mark.parametrize(("change", "message"), [
    ("missing_rule", "规则覆盖缺失"),
    ("revision_gap", "规则版本流不完整"),
    ("duplicate", "规则快照身份重复"),
    ("unsorted", "规则快照必须排序"),
    ("unknown_source", "规则引用了未知来源"),
    ("classification", "规则与 instrument classification 不一致"),
    ("extra_field", "schema 不匹配"),
])
def test_project_bundle_validation_preserves_rejections(change, message) -> None:
    payload = _project_rule_bundle_payload()
    rule = payload["rules"][0]
    if change == "missing_rule":
        payload["rules"] = [item for item in payload["rules"] if item["rule_id"] != rule["rule_id"]]
    elif change == "revision_gap":
        rule["revision"] = 7
    elif change == "duplicate":
        payload["rules"].insert(0, dict(rule))
    elif change == "unsorted":
        payload["rules"].reverse()
    elif change == "unknown_source":
        rule["source_ids"] = ["unknown"]
    elif change == "classification":
        rule["asset_class"] = "cn_fund"
    else:
        rule["extra"] = True
    with pytest.raises(MinuteRuleSnapshotError, match=message):
        MinuteRuleSnapshotBundle.from_dict(payload)


def test_project_revision_validation_does_not_rescan_all_rules_per_rule_id(monkeypatch) -> None:
    from dataclasses import replace

    payload = _project_rule_bundle_payload()
    original = next(rule for rule in _rebundle(payload).rules if rule.status == "supported")
    payload["rules"].extend(
        replace(original, rule_id=f"rule.project.extra_{index:03d}.v1", revision=revision).to_dict()
        for index in range(64) for revision in range(1, 4)
    )
    payload["rules"].sort(key=lambda item: (item["instrument_id"], item["rule_id"], item["revision"]))
    bundle = _rebundle(payload)
    original_getattribute = MinuteRuleSnapshot.__getattribute__
    accesses = 0

    def counted_getattribute(self, name):
        nonlocal accesses
        if name == "rule_id":
            accesses += 1
        return original_getattribute(self, name)

    monkeypatch.setattr(MinuteRuleSnapshot, "__getattribute__", counted_getattribute)
    bundle.__post_init__()
    assert accesses <= 10 * len(bundle.rules)


@pytest.mark.parametrize("revision", [True, 1.0])
def test_project_bundle_parser_rejects_non_integer_revision(revision) -> None:
    payload = _project_rule_bundle_payload()
    payload["rules"][0]["revision"] = revision
    with pytest.raises(MinuteRuleSnapshotError, match="revision 必须是整数"):
        MinuteRuleSnapshotBundle.from_dict(payload)


def test_project_bundle_constructor_keeps_revision_type_rejection() -> None:
    from dataclasses import replace

    bundle = _rebundle(_project_rule_bundle_payload())
    original = bundle.rules[0]
    rules = (replace(original, revision=float(original.revision)), *bundle.rules[1:])
    with pytest.raises(TypeError):
        replace(bundle, rules=rules)


@pytest.mark.parametrize("project_scope", [False, True])
def test_bundle_validation_leaves_scalar_rule_identity_lazy(project_scope, monkeypatch) -> None:
    payload = _project_rule_bundle_payload() if project_scope else load_minute_rule_snapshot_bundle().to_dict()
    bundle = _rebundle(payload)
    assert bundle.bundle_hash == typed_canonical_hash(bundle.identity_payload())
    expected = [typed_canonical_hash(rule.to_dict()) for rule in bundle.rules]
    assert all("_scalar_snapshot_hash" not in rule.__dict__ for rule in bundle.rules)
    real_bytes = MinuteRuleSnapshot._scalar_identity_bytes
    calls = []

    def counted_encoding(self):
        calls.append(self)
        return real_bytes(self)

    monkeypatch.setattr(MinuteRuleSnapshot, "_scalar_identity_bytes", counted_encoding)
    assert bundle.rules[0].snapshot_hash == expected[0]
    assert len(calls) == 1
    assert calls[0] is bundle.rules[0]
    assert all("_scalar_snapshot_hash" not in rule.__dict__ for rule in bundle.rules[1:])
    assert [rule.snapshot_hash for rule in bundle.rules] == expected
    assert len(calls) == len(bundle.rules)
    assert all(actual is rule for actual, rule in zip(calls, bundle.rules))
    assert [rule.snapshot_hash for rule in bundle.rules] == expected
    assert len(calls) == len(bundle.rules)


@pytest.mark.parametrize("observations", [
    ("09:30:00", "09:31:00", "09:59:59", "10:00:00", "10:01:00"),
    ("10:01:00", "09:31:00", "09:30:00", "10:00:00", "09:59:59"),
])
def test_resolver_visible_interval_tracks_revision_and_each_decision(observations) -> None:
    from dataclasses import replace
    from types import SimpleNamespace

    bundle = load_minute_rule_snapshot_bundle()
    original = next(rule for rule in bundle.rules if rule.status == "supported")
    day = date(2024, 1, 2)
    first = replace(original, effective_from=day, effective_to=day,
                    available_at=_instant("2024-01-02T09:30:00+08:00"))
    second = replace(first, revision=first.revision + 1,
                     available_at=_instant("2024-01-02T10:00:00+08:00"))
    next_day = replace(first, revision=second.revision + 1,
                       effective_from=date(2024, 1, 3), effective_to=date(2024, 1, 3))
    resolver = MinuteRuleResolver(SimpleNamespace(sources=bundle.sources, rules=(first, second, next_day)))
    args = dict(rule_id=first.rule_id, instrument_id=first.instrument_id)
    for clock in observations:
        observed = _instant(f"2024-01-02T{clock}+08:00")
        actual = resolver.resolve(**args, effective_on=day, as_of=observed)
        assert actual.rule is (second if observed >= second.available_at else first)
        assert actual.decision_at == observed
    assert resolver.resolve(**args, effective_on=next_day.effective_from,
                            as_of=_instant("2024-01-03T09:31:00+08:00")).rule is next_day
    assert resolver.resolve(**args, effective_on=day, as_of=first.available_at).rule is first
    with pytest.raises(MinuteRuleSnapshotError, match="带时区"):
        resolver.resolve(**args, effective_on=day, as_of=datetime(2024, 1, 2, 9, 31))
    with pytest.raises(MinuteRuleSnapshotError, match="明确交易日"):
        resolver.resolve(**args, effective_on=first.available_at, as_of=first.available_at)
