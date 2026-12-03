"""多证券 PIT 快照、规则绑定及 pre 锚点的独立复核。"""
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo
import json
from research_pipeline.data_plane import minute_adjustment as production
from research_pipeline.domain import CorporateAction, InstrumentKey
from research_pipeline.platform import canonical_json, typed_canonical_hash
TZ = ZoneInfo('Asia/Shanghai')
DAY = date(2023, 6, 14)
START = datetime(2023, 6, 13, 9, 30, tzinfo=TZ)
END = datetime(2023, 6, 16, tzinfo=TZ)
CLOCK = datetime(2023, 6, 15, 15, tzinfo=TZ)
EFFECTIVE = datetime(2023, 6, 14, 9, 30, tzinfo=TZ)
A = InstrumentKey('000001.XSHE', 'cn_stock', 'XSHE', 'CNY', 'stock')
B = InstrumentKey('600000.XSHG', 'cn_stock', 'XSHG', 'CNY', 'stock')

def _fixtures():
    actions = [CorporateAction('dividend', 1, 'cash_dividend', A.instrument_hash, START, START.date(), DAY, DAY, DAY, cash_per_share_units=100, contract_version=2, source_ref='source/A'), CorporateAction('split', 1, 'split', B.instrument_hash, START, START.date(), DAY, DAY, DAY, ratio_numerator=2, contract_version=2, source_ref='source/B', shares_arrival_date=DAY, shares_sellable_date=DAY)]
    (rows, artifacts) = ([], {})
    for (instrument, action) in zip((A, B), actions):
        refs = {'daily': {'reference_id': instrument.instrument_hash}}
        snapshot = production.build_adjustment_factor_snapshot(instrument_id=instrument.instrument_id, asset_class='cn_stock', as_of=CLOCK, applicable_start=START, applicable_end=END, initial_factor_date=date(2023, 6, 12), initial_factor=Decimal('1'), source_revision_hash=typed_canonical_hash(refs), corporate_actions=(action,), effective_times={DAY: EFFECTIVE}, previous_closes={DAY: Decimal('10')}).to_dict()
        candidates = [action.to_dict()]
        identity = typed_canonical_hash(snapshot)
        action_hash = typed_canonical_hash(candidates)
        effective = {DAY.isoformat(): EFFECTIVE.isoformat()}
        closes = {DAY.isoformat(): '10'}
        rows.append(dict(instrument_id=instrument.instrument_id, contract_version='runtime-minute-adjustment-snapshot-v2', snapshot_json=canonical_json(snapshot), included_actions_json=canonical_json(candidates), candidate_actions_json=canonical_json(candidates), effective_times_json=canonical_json(effective), previous_closes_json=canonical_json(closes), input_references_json=canonical_json(refs), corporate_action_snapshot_hash=action_hash, financial_corporate_actions_json=canonical_json(candidates), adjustment_audit_json=canonical_json(dict(status='pass', source_adjustment_mode='post', snapshot_identity_hash=identity, corporate_action_snapshot_hash=action_hash, included_action_hashes=[action.action_hash], checked_relation_count=0, reason=None, contract_version='minute-adjustment-audit-v1'))))
        artifacts[instrument.instrument_id] = dict(adjustment_snapshot=snapshot, adjustment_snapshot_identity_hash=identity, adjustment_candidates=candidates, adjustment_effective_times=effective, adjustment_previous_closes=closes, financial_corporate_actions=candidates)
    target = dict(adjustment_snapshots=artifacts, financial_corporate_actions=[a.to_dict() for a in actions])
    return (rows, target)


def test_two_stocks_have_independent_hand_calculated_factors():
    rows, artifacts = _fixtures()
    assert {row["instrument_id"] for row in rows} == {A.instrument_id, B.instrument_id}
    expected = {A.instrument_id: Decimal(10) / Decimal(9), B.instrument_id: Decimal(2)}
    for row in rows:
        instrument = row["instrument_id"]
        snapshot = json.loads(row["snapshot_json"])
        assert Decimal(snapshot["factor_segments"][-1]["factor"]) == expected[instrument]
        assert artifacts["adjustment_snapshots"][instrument]["adjustment_snapshot"] == snapshot
        actions = json.loads(row["financial_corporate_actions_json"])
        expected_key = A.instrument_hash if instrument == A.instrument_id else B.instrument_hash
        assert all(action["instrument_hash"] == expected_key for action in actions)
