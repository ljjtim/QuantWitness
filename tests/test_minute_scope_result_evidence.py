"""列式分钟范围的生产读取、历史选版与内容绑定。"""
from copy import deepcopy

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.domain import MinuteRuleSnapshotBundle
from research_pipeline.domain.minute_scope_input import write_minute_scope_input, load_minute_scope_input
from research_pipeline.domain.minute_rule_snapshots import MinuteRuleSnapshotError


def test_columnar_project_revisions_are_selected_independently(tmp_path):
    from research_pipeline.domain import MinuteRuleResolver, SessionCalendarResolver
    from tests.test_minute_project_scope import project_inputs, seal, CODE, START, END

    sessions, rules = project_inputs(codes=(CODE,))
    payload = rules.to_dict()
    original = next(row for row in payload["rules"] if row["rule_id"].endswith(".trading_fee.v1"))
    later = deepcopy(original)
    later.update(revision=2, available_at="2024-01-09T00:00:00+08:00")
    later["parameters"]["commission_ppm"] = 300
    payload["rules"].append(later)
    payload["rules"].sort(key=lambda row: (row["instrument_id"], row["rule_id"], row["revision"]))
    rules = seal(payload, MinuteRuleSnapshotBundle)
    reference = write_minute_scope_input(tmp_path, name="revisions", calendar=sessions, rules=rules)
    loaded = load_minute_scope_input(tmp_path, reference)
    resolver = MinuteRuleResolver(loaded.rules)
    binding = resolver.resolve(rule_id=original["rule_id"], instrument_id=CODE,
        effective_on=START.date(), as_of=START)
    assert binding.rule.revision == original["revision"]
    assert binding.rule.available_at <= START
    assert len([row for row in loaded.rules.rules if row.rule_id == original["rule_id"]]) == 2


def test_explicit_scope_root_rejects_content_or_reference_changes(tmp_path):
    from tests.test_minute_project_scope import project_inputs

    sessions, rules = project_inputs()
    reference = write_minute_scope_input(tmp_path, name="scope", calendar=sessions, rules=rules)
    assert load_minute_scope_input(tmp_path, reference).rules.bundle_hash == rules.bundle_hash
    changed = deepcopy(reference)
    changed["rules_hash"] = "f" * 64
    with pytest.raises(MinuteRuleSnapshotError):
        load_minute_scope_input(tmp_path, changed)
    path = tmp_path / "minute-scopes/scope/rules.parquet"
    table = pq.read_table(path)
    rows = table.to_pylist()
    rows[0]["available_at"] = "2099-01-01T00:00:00+08:00"
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
    with pytest.raises(MinuteRuleSnapshotError):
        load_minute_scope_input(tmp_path, reference)
