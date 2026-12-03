"""直接写入的逐日规则须保留 PIT、消费格式和冻结身份。"""
from dataclasses import replace
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.domain import minute_scope_columnar, minute_scope_input as scopes
from research_pipeline.domain.minute_rule_snapshots import MinuteRuleSnapshotError
from research_pipeline.runtime.lean.inputs import action_reference_units, frozen_rule_files
from tests.test_minute_project_scope import CODE, END, START, project_inputs


@pytest.mark.parametrize("failure", [None, "unavailable", "duplicate", "intraday"])
def test_direct_columnar_scope(tmp_path, monkeypatch, failure):
    calendar, rules = project_inputs(codes=(CODE,))
    dated = []
    for rule in rules.rules:
        if rule.rule_id.endswith((".instrument_lifecycle.v1", ".suspension.v1")):
            for revision, day in enumerate((START.date(), END.date()), 1):
                dated.append(replace(rule, effective_from=day, effective_to=day, revision=revision))
        else:
            dated.append(rule)
    rules = replace(rules, rules=tuple(dated), bundle_hash=None)
    original = tmp_path / "original"
    scopes.write_minute_scope_input(original, name="scope", calendar=calendar, rules=rules)
    directory = original / "minute-scopes" / "scope"
    daily = pq.read_table(directory / scopes.DAILY_REFERENCE_FILE)
    low = tuple(rule for rule in rules.rules if rule.effective_from != rule.effective_to)
    parameters = [json.loads(row["parameters"]) for row in pq.read_table(directory / "parameters.parquet").to_pylist()]
    request = dict(instruments=(CODE,), start_at=START, end_at=END)
    previous = daily["prices_reference_previous_close_units"][0].as_py()

    def change(table, name, values):
        index = table.schema.get_field_index(name)
        return table.set_column(index, name, pa.array(values, type=table.schema.field(index).type))

    if failure == "duplicate":
        daily = change(daily, "prices_revision", [1, 1])
        match = "版本流不完整"
    elif failure == "unavailable":
        daily = change(daily, "prices_available_at", ["2024-01-08T10:00:00+08:00", "2024-01-08T15:00:00+08:00"])
        match = "rule_snapshot_unavailable_at_decision"
    elif failure == "intraday":
        revised = change(daily.slice(0, 1), "prices_revision", [3])
        for name in revised.column_names:
            if name.startswith(("lifecycle_", "suspension_")):
                revised = change(revised, name, [None])
        revised = change(revised, "prices_available_at", ["2024-01-08T10:00:00+08:00"])
        revised = change(revised, "prices_high_limit_units", [1])
        daily = pa.concat_tables([daily.slice(0, 1), revised, daily.slice(1)])
        match = "价格规则无效"

    def forbidden(*args, **kwargs):
        pytest.fail("列式规则不应恢复逐日快照")

    monkeypatch.setattr(scopes, "_load_scope_rules", forbidden)
    omitted = [f"{section}_{field}" for section in ("lifecycle", "prices", "suspension")
               for field in ("rule_id", "status", "contract_version")]
    inputs = dict(name="scope", calendar=calendar, bundle_id=rules.bundle_id, sources=rules.sources,
                  instruments=rules.instruments, daily_rows=daily.drop(omitted).to_batches(max_chunksize=1),
                  rules=low, parameter_sets=parameters, coverage_requests=[request])
    if failure:
        with pytest.raises(MinuteRuleSnapshotError, match=match):
            scopes.write_columnar_minute_scope_input(tmp_path, **inputs)
        assert not (tmp_path / "minute-scopes" / "scope").exists()
        return
    monkeypatch.setattr(minute_scope_columnar, "_daily_rules", forbidden)
    with monkeypatch.context() as patch:
        patch.setattr(minute_scope_columnar, "_daily_batches", forbidden)
        original_digest = scopes._digest_file
        def digest(path, *args):
            assert path.name != scopes.DAILY_REFERENCE_FILE
            return original_digest(path, *args)
        patch.setattr(scopes, "_digest_file", digest)
        reference = scopes.write_columnar_minute_scope_input(tmp_path, **inputs)
    source = scopes.load_minute_scope_input(tmp_path, reference)
    assert source.has_admitted_coverage(**request)
    source.require_coverage(**(request | {"end_at": END.replace(hour=13)}))
    _, digest = scopes.freeze_minute_scope_input(source, tmp_path / "plan", final_root=tmp_path / "plan")
    frozen = scopes.load_frozen_minute_scope(tmp_path / "plan", reference, manifest_digest=digest, strict=True)
    assert frozen.has_admitted_coverage(**request)
    assert frozen.calendar == calendar
    assert action_reference_units(frozen_rule_files(frozen), "cn_stock", [(CODE, "2024-01-08")]) == {
        (CODE, "2024-01-08"): previous
    }
    path = tmp_path / "plan" / "minute-scopes" / "scope" / scopes.DAILY_REFERENCE_FILE
    path.chmod(0o600)
    pq.write_table(daily.slice(0, 1), path)
    with pytest.raises(MinuteRuleSnapshotError, match="摘要不一致"):
        scopes.load_frozen_minute_scope(tmp_path / "plan", reference, manifest_digest=digest)
