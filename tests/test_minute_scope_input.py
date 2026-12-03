"""列式分钟来源的完整往返、历史版本与固定来源绑定。"""
from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from datetime import datetime
import json
import math
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research_pipeline.domain.minute_scope_input import (
    DAILY_REFERENCE_FILE, MINUTE_SCOPE_INPUT_VERSION, MinuteScopeInput, copy_minute_scope_input,
    _columnar_calendar_hash, _digest_file, freeze_minute_scope_input,
    load_frozen_minute_scope, load_minute_scope_calendar,
    load_minute_scope_input, validate_minute_scope_reference, write_minute_scope_input,
)
from research_pipeline.domain.minute_rule_snapshots import (
    MinuteRuleResolver, MinuteRuleSnapshotBundle, MinuteRuleSnapshotError,
)
from research_pipeline.domain.session_calendar import SessionCalendarError, SessionPolicyBundle
from tests.test_minute_project_scope import CODE, END, START, project_inputs, seal


@pytest.fixture
def inputs():
    return project_inputs()


def write(root, inputs, name="stock_scope"):
    return write_minute_scope_input(root, name=name, calendar=inputs[0], rules=inputs[1])


def directory(root, reference):
    return root / "minute-scopes" / reference["name"]


def rewrite_table(path, change):
    table = pq.read_table(path)
    rows = table.to_pylist()
    change(rows)
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)


def refresh_file_digest(path):
    manifest_path = path.parent / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    manifest["files"][path.name] = _digest_file(path)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")


def test_all_fields_roundtrip_and_templates_are_shared(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    assert reference == {
        "contract_version": MINUTE_SCOPE_INPUT_VERSION, "name": "stock_scope",
        "calendar_hash": inputs[0].bundle_hash, "rules_hash": inputs[1].bundle_hash,
        "calendar_files_hash": _columnar_calendar_hash(json.loads(
            (directory(tmp_path, reference) / "manifest.json").read_bytes())),
    }
    loaded = load_minute_scope_input(tmp_path, reference)
    assert isinstance(loaded, MinuteScopeInput)
    assert isinstance(loaded.reference, MappingProxyType)
    assert loaded.reference == reference
    with pytest.raises(TypeError):
        loaded.reference["name"] = "other"
    assert loaded.root == tmp_path
    assert loaded.calendar == inputs[0]
    assert loaded.rules == inputs[1]
    assert loaded.calendar.to_dict() == inputs[0].to_dict()
    assert loaded.rules.to_dict() == inputs[1].to_dict()
    with pytest.raises(FrozenInstanceError):
        loaded.root = Path("other")
    assert loaded.calendar.policies[0].segments is loaded.calendar.policies[1].segments
    target = directory(tmp_path, reference)
    assert pq.read_metadata(target / "segments.parquet").num_rows == 1
    assert pq.read_metadata(target / "policies.parquet").num_rows == len(inputs[0].policies)
    daily = pq.read_table(target / DAILY_REFERENCE_FILE)
    assert len(daily) == 4
    assert daily["prices_high_limit_units"].null_count == 0
    assert pq.read_metadata(target / "rules.parquet").num_rows + len(daily) == len(inputs[1].rules)
    assert pq.read_metadata(target / "parameters.parquet").num_rows < len(inputs[1].rules)


def test_loading_uses_typed_constructors_without_whole_bundle_from_dict(tmp_path, inputs, monkeypatch):
    reference = write(tmp_path, inputs)

    def forbidden(*args, **kwargs):
        raise AssertionError("不应构造完整 JSON bundle 或调用 resolver")

    monkeypatch.setattr(SessionPolicyBundle, "from_dict", forbidden)
    monkeypatch.setattr(MinuteRuleSnapshotBundle, "from_dict", forbidden)
    monkeypatch.setattr(MinuteRuleResolver, "__init__", forbidden)
    loaded = load_minute_scope_input(tmp_path, reference)
    assert loaded.calendar == inputs[0]
    assert loaded.rules == inputs[1]


def test_revisions_future_versions_and_policy_chain_survive(tmp_path, inputs):
    calendar_payload = inputs[0].to_dict()
    previous = inputs[0].policies[0]
    future = previous.to_dict()
    future.update(revision=2, available_at="2030-01-01T00:00:00+08:00",
                  previous_policy_hash=previous.policy_hash)
    calendar_payload["policies"].append(future)
    calendar_payload["policies"].sort(key=lambda row: (
        row["policy_id"], row["revision"], row["instrument"]["instrument_id"],
    ))
    calendar = seal(calendar_payload, SessionPolicyBundle)
    payload = inputs[1].to_dict()
    row = next(item for item in payload["rules"] if item["instrument_id"] == CODE and item["revision"] == 2)
    future_rule = deepcopy(row)
    future_rule.update(revision=3, available_at="2030-01-01T09:31:00+08:00")
    payload["rules"].append(future_rule)
    payload["rules"].sort(key=lambda item: (item["instrument_id"], item["rule_id"], item["revision"]))
    for source in payload["sources"]:
        if source["source_kind"] == "repository_snapshot":
            source["locator"] = "fixture://calendar#" + calendar.bundle_hash
    rules = seal(payload, MinuteRuleSnapshotBundle)
    reference = write(tmp_path, (calendar, rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    assert loaded.calendar == calendar
    assert loaded.rules == rules
    assert next(item for item in loaded.calendar.policies if item.revision == 2).previous_policy_hash == previous.policy_hash
    assert any(item.available_at == datetime.fromisoformat("2030-01-01T09:31:00+08:00")
               and item.revision == 3 for item in loaded.rules.rules)
    daily_rows = pq.read_table(directory(tmp_path, reference) / DAILY_REFERENCE_FILE).to_pylist()
    revised = [row for row in daily_rows if row["prices_revision"] == 3]
    assert len(revised) == 1
    assert revised[0]["prices_available_at"] == "2030-01-01T09:31:00+08:00"
    assert revised[0]["suspension_revision"] is None


def test_heterogeneous_parameter_types_roundtrip(tmp_path, inputs):
    payload = inputs[1].to_dict()
    payload["rules"][0]["parameters"].update({
        "null": None, "integer": 1, "boolean": True, "float": 1.0, "negative_zero": -0.0,
        "unicode": "价格", "empty": [], "nested": [None, False, 1, 1.0, {"values": ["A", None]}],
    })
    rules = seal(payload, MinuteRuleSnapshotBundle)
    reference = write(tmp_path, (inputs[0], rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    assert loaded.rules == rules
    parameters = dict(loaded.rules.rules[0].parameters)
    assert type(parameters["integer"]) is int
    assert type(parameters["boolean"]) is bool
    assert type(parameters["float"]) is float
    assert type(parameters["nested"][2]) is int
    assert type(parameters["nested"][3]) is float
    assert math.copysign(1, parameters["negative_zero"]) == -1


@pytest.mark.parametrize("filename", [
    "manifest.json", "instruments.parquet", "policies.parquet", "segments.parquet",
    "parameters.parquet", "rules.parquet", "sources.parquet",
])
def test_missing_required_file_is_rejected(tmp_path, inputs, filename):
    reference = write(tmp_path, inputs)
    (directory(tmp_path, reference) / filename).unlink()
    with pytest.raises(MinuteRuleSnapshotError, match="缺文件"):
        load_minute_scope_input(tmp_path, reference)


def test_unknown_file_is_rejected(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    (directory(tmp_path, reference) / "rules-extra.parquet").write_text("unexpected", encoding="utf-8")
    with pytest.raises(MinuteRuleSnapshotError, match="未知文件"):
        load_minute_scope_input(tmp_path, reference)


@pytest.mark.parametrize("changes", [
    {"name": "../scope"}, {"name": ""}, {"name": "scope/name"}, {"name": "scope.name"},
    {"name": "CON"}, {"contract_version": "v0"}, {"calendar_hash": "invalid"},
    {"rules_hash": 3}, {"extra": "value"},
])
def test_invalid_small_reference_is_rejected(inputs, changes):
    reference = dict(contract_version=MINUTE_SCOPE_INPUT_VERSION, name="scope",
                     calendar_hash=inputs[0].bundle_hash, rules_hash=inputs[1].bundle_hash)
    with pytest.raises(MinuteRuleSnapshotError):
        validate_minute_scope_reference({**reference, **changes})


def test_descriptor_must_match_manifest(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    with pytest.raises(MinuteRuleSnapshotError, match="descriptor"):
        load_minute_scope_input(tmp_path, {**reference, "rules_hash": "0" * 64})


@pytest.mark.parametrize("filename,field,value", [
    ("rules.parquet", "status", "unsupported"),
    ("sources.parquet", "locator", "fixture://unrelated"),
    ("policies.parquet", "previous_policy_hash", "0" * 64),
    ("instruments.parquet", "in_rules", False),
    ("rules.parquet", "parameter_index", -1),
])
def test_tampered_source_or_bundle_is_rejected(tmp_path, inputs, filename, field, value):
    reference = write(tmp_path, inputs)
    rewrite_table(directory(tmp_path, reference) / filename, lambda rows: rows[0].update({field: value}))
    with pytest.raises((MinuteRuleSnapshotError, SessionCalendarError)):
        load_minute_scope_input(tmp_path, reference)


def test_valid_bundles_with_wrong_calendar_binding_are_rejected(tmp_path, inputs):
    payload = inputs[1].to_dict()
    for source in payload["sources"]:
        if source["source_kind"] == "repository_snapshot":
            source["locator"] = "fixture://calendar#" + "0" * 64
    wrong_rules = seal(payload, MinuteRuleSnapshotBundle)
    with pytest.raises(MinuteRuleSnapshotError, match="完整日历来源"):
        write(tmp_path, (inputs[0], wrong_rules))
    assert not (tmp_path / "minute-scopes").exists()


def test_same_origin_repeat_write_copy_and_conflicts(tmp_path, inputs):
    source_root, target_root = tmp_path / "source", tmp_path / "target"
    reference = write(source_root, inputs)
    source = load_minute_scope_input(source_root, reference)
    assert write(source_root, inputs) == reference
    assert copy_minute_scope_input(source, target_root) == reference
    assert copy_minute_scope_input(source, source_root) == reference
    assert copy_minute_scope_input(source, target_root) == reference
    assert load_minute_scope_input(target_root, reference).rules == inputs[1]
    payload = inputs[1].to_dict()
    payload["bundle_id"] += "-other"
    other = seal(payload, MinuteRuleSnapshotBundle)
    with pytest.raises(MinuteRuleSnapshotError):
        write(target_root, (inputs[0], other))
    wrong_object = replace(source, reference={**reference, "rules_hash": other.bundle_hash})
    with pytest.raises(MinuteRuleSnapshotError, match="descriptor"):
        copy_minute_scope_input(wrong_object, source_root)
    assert load_minute_scope_input(source_root, reference).rules == inputs[1]
    assert load_minute_scope_input(target_root, reference).rules == inputs[1]


def test_copy_requires_valid_source_layout_without_new_digest(tmp_path, inputs, monkeypatch):
    reference = write(tmp_path / "source", inputs)
    source = load_minute_scope_input(tmp_path / "source", reference)

    def forbidden(*args, **kwargs):
        raise AssertionError("复制不应重新计算来源身份")

    monkeypatch.setattr(MinuteRuleSnapshotBundle, "_identity_hash", forbidden)
    assert copy_minute_scope_input(source, tmp_path / "target") == reference
    (directory(source.root, reference) / "sources.parquet").unlink()
    with pytest.raises(MinuteRuleSnapshotError, match="缺文件"):
        copy_minute_scope_input(source, tmp_path / "new-target")


def test_published_bundles_and_unsupported_records_roundtrip(tmp_path):
    from research_pipeline.domain import load_minute_rule_snapshot_bundle, load_session_policy_bundle

    calendar = load_session_policy_bundle()
    rules = load_minute_rule_snapshot_bundle()
    reference = write(tmp_path, (calendar, rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    assert loaded.calendar == calendar
    assert loaded.rules == rules
    assert any(row.available_at is None and row.unsupported_reason is not None for row in loaded.rules.rules)


def test_parquet_schema_and_physical_order_are_checked(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    path = directory(tmp_path, reference) / "rules.parquet"
    original = pq.read_table(path)
    pq.write_table(original.drop(["available_at"]), path)
    refresh_file_digest(path)
    with pytest.raises(MinuteRuleSnapshotError, match="列或类型"):
        load_minute_scope_input(tmp_path, reference)
    rows = list(reversed(original.to_pylist()))
    pq.write_table(pa.Table.from_pylist(rows, schema=original.schema), path)
    refresh_file_digest(path)
    with pytest.raises(MinuteRuleSnapshotError, match="必须排序"):
        load_minute_scope_input(tmp_path, reference)


def test_manifest_bundle_metadata_is_part_of_original_identity(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    path = directory(tmp_path, reference) / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["rules"]["bundle_id"] += "-other"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(MinuteRuleSnapshotError, match="hash 不一致"):
        load_minute_scope_input(tmp_path, reference)


def test_changed_parameter_values_are_rejected_on_second_load(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    assert load_minute_scope_input(tmp_path, reference).rules.bundle_hash == reference["rules_hash"]
    path = directory(tmp_path, reference) / "parameters.parquet"

    def change(rows):
        payload = json.loads(rows[0]["parameters"])
        payload["price_scale"] = 7
        rows[0]["parameters"] = json.dumps(payload)

    rewrite_table(path, change)
    with pytest.raises(MinuteRuleSnapshotError, match="文件摘要不一致"):
        load_minute_scope_input(tmp_path, reference)
    refresh_file_digest(path)
    with pytest.raises(MinuteRuleSnapshotError, match="规则 bundle hash 不一致"):
        load_minute_scope_input(tmp_path, reference)


@pytest.mark.parametrize("bundle", ["calendar", "rules"])
@pytest.mark.parametrize("field,value", [
    ("binding_hash", "0" * 64), ("minute_capability_manifest_hash", "0" * 64),
    ("consumer_id", "domain.invalid.consumer"), ("contract_version", "invalid-binding-v0"),
])
def test_full_capability_binding_is_checked_on_load(tmp_path, inputs, bundle, field, value):
    reference = write(tmp_path, inputs)
    path = directory(tmp_path, reference) / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest[bundle]["capability_binding"][field] = value
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises((MinuteRuleSnapshotError, SessionCalendarError), match="binding|绑定|consumer|列式日历文件身份不一致"):
        load_minute_scope_input(tmp_path, reference)


def test_loader_checks_binding_between_individually_valid_bundles(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    payload = inputs[1].to_dict()
    for source in payload["sources"]:
        if source["source_kind"] == "repository_snapshot":
            source["locator"] = "fixture://calendar#" + "0" * 64
    rules = seal(payload, MinuteRuleSnapshotBundle)
    root = directory(tmp_path, reference)
    new_reference = {**reference, "rules_hash": rules.bundle_hash}
    path = root / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["reference"] = new_reference
    path.write_text(json.dumps(manifest), encoding="utf-8")

    def change_sources(rows):
        for row in rows:
            if row["source_kind"] == "repository_snapshot":
                row["locator"] = "fixture://calendar#" + "0" * 64

    rewrite_table(root / "sources.parquet", change_sources)
    refresh_file_digest(root / "sources.parquet")
    with pytest.raises(MinuteRuleSnapshotError, match="完整日历来源"):
        load_minute_scope_input(tmp_path, new_reference)


def test_frozen_mapping_reference_and_json_return_values(tmp_path, inputs):
    reference = write(tmp_path / "source", inputs)
    frozen = MappingProxyType(reference)
    assert type(validate_minute_scope_reference(frozen)) is dict
    source = load_minute_scope_input(tmp_path / "source", frozen)
    assert isinstance(source.reference, MappingProxyType)
    copied = copy_minute_scope_input(source, tmp_path / "target")
    assert type(copied) is dict
    assert json.loads(json.dumps(copied)) == reference
    repeated = write(tmp_path / "source", inputs)
    assert type(repeated) is dict
    assert repeated == reference


def test_source_reference_freezes_an_independent_copy(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    source = load_minute_scope_input(tmp_path, reference)
    reference["name"] = "other"
    assert source.reference["name"] == "stock_scope"


def test_new_write_and_copy_do_not_load_bundles_again(tmp_path, inputs, monkeypatch):
    from research_pipeline.domain import minute_scope_input as codec

    source_root = tmp_path / "source"
    target_root = tmp_path / "target"
    reference = write(source_root, inputs)
    source = load_minute_scope_input(source_root, reference)
    copied = copy_minute_scope_input(source, target_root)
    assert copied == reference

    def forbidden(*args, **kwargs):
        raise AssertionError("已装载来源的写出或复制不应再次装载 bundle")

    monkeypatch.setattr(codec, "load_minute_scope_input", forbidden)
    assert type(write(tmp_path / "new-source", inputs)) is dict
    assert type(copy_minute_scope_input(source, tmp_path / "new-target")) is dict


def test_copy_refuses_existing_target_with_different_origin(tmp_path, inputs):
    reference = write(tmp_path / "source", inputs)
    source = load_minute_scope_input(tmp_path / "source", reference)
    payload = inputs[1].to_dict()
    payload["bundle_id"] += "-other"
    other = seal(payload, MinuteRuleSnapshotBundle)
    other_reference = write(tmp_path / "target", (inputs[0], other))
    with pytest.raises(MinuteRuleSnapshotError, match="descriptor"):
        copy_minute_scope_input(source, tmp_path / "target")
    assert load_minute_scope_input(tmp_path / "target", other_reference).rules == other


def test_parameter_templates_reuse_typed_tuples_and_nested_values(tmp_path, inputs):
    payload = inputs[1].to_dict()
    for row in payload["rules"]:
        if row["rule_id"].endswith(".settlement.v1"):
            row["parameters"]["nested"] = [None, {"values": [False, 1, 1.0]}]
    rules = seal(payload, MinuteRuleSnapshotBundle)
    reference = write(tmp_path, (inputs[0], rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    settlements = [row for row in loaded.rules.rules if row.rule_id.endswith(".settlement.v1")]
    assert len(settlements) == 2
    assert settlements[0].parameters is settlements[1].parameters
    assert dict(settlements[0].parameters)["nested"] is dict(settlements[1].parameters)["nested"]
    assert loaded.rules == rules


def test_writer_encodes_shared_scalar_parameters_once(tmp_path, inputs, monkeypatch):
    from research_pipeline.domain import minute_scope_input as module
    originals = inputs[1]
    shared = {}
    rows = []
    for rule in originals.rules:
        encoded = json.dumps(dict(rule.parameters), sort_keys=True)
        parameters = shared.setdefault(encoded, rule.parameters)
        rows.append(replace(rule, parameters=parameters))
    static = {json.dumps(dict(rule.parameters), sort_keys=True) for rule in rows
              if not rule.rule_id.endswith(".price_limit.v1")}
    rules = replace(originals, rules=tuple(rows))
    dumps = module.json.dumps
    encoded_parameters = []

    def counted(value, **kwargs):
        if kwargs.get('allow_nan') is False and isinstance(value, dict) and json_key(value) in static:
            encoded_parameters.append(json_key(value))
        return dumps(value, **kwargs)

    def json_key(value):
        return dumps(value, sort_keys=True)

    with monkeypatch.context() as patch:
        patch.setattr(module.json, 'dumps', counted)
        reference = write_minute_scope_input(tmp_path, name='stock_scope', calendar=inputs[0], rules=rules)
    assert len(encoded_parameters) == len(static)
    assert load_minute_scope_input(tmp_path, reference).rules == rules


def test_reuse_admitted_rule_coverage_checks_files_without_restoring_daily_rules(tmp_path, inputs, monkeypatch):
    from research_pipeline.domain import minute_scope_input as module
    from research_pipeline.packages.minute_scope_admission import load_graph_minute_scopes

    request = dict(instruments=(CODE,), start_at=START, end_at=END)
    reference = write_minute_scope_input(tmp_path / "source", name="stock_scope", calendar=inputs[0],
        rules=inputs[1], coverage_requests=[request])

    def forbidden(*args, **kwargs):
        pytest.fail("相同覆盖的普通准入不应恢复逐日规则和会话对象")

    monkeypatch.setattr(module, "_load_scope_rules", forbidden)
    monkeypatch.setattr(module, "_load_scope_calendar", forbidden)
    scope = load_graph_minute_scopes(tmp_path / "source", [{"minute_scope": reference}])["stock_scope"]
    assert scope.has_admitted_coverage(**request)
    assert not scope.has_admitted_coverage(**(request | {"end_at": START.replace(hour=12)}))
    frozen, digest = module.freeze_minute_scope_input(scope, tmp_path / "plan", final_root=tmp_path / "plan")
    assert module.load_frozen_minute_scope(frozen.root, reference, manifest_digest=digest).reference == reference
    manifest = directory(tmp_path / "source", reference) / "manifest.json"
    original = manifest.read_text(encoding="utf-8")
    payload = json.loads(original)
    payload["admitted_rule_coverage"][0]["start_at"] = "2024-01-07T01:30:00+00:00"
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(MinuteRuleSnapshotError, match="覆盖证明与清单摘要不一致"):
        load_graph_minute_scopes(tmp_path / "source", [{"minute_scope": reference}])
    manifest.write_text(original, encoding="utf-8")
    path = directory(tmp_path / "source", reference) / DAILY_REFERENCE_FILE
    rewrite_table(path, lambda rows: rows[0].update({"prices_high_limit_units": 1}))
    with pytest.raises(MinuteRuleSnapshotError, match="摘要不一致"):
        load_graph_minute_scopes(tmp_path / "source", [{"minute_scope": reference}])


def test_loaded_rules_share_immutable_fields_and_parameter_pairs(tmp_path, inputs):
    rows = tuple(replace(rule, parameters=(('common', 'shared immutable parameter'), ('unique', index)))
                 if rule.status == 'supported' else rule
                 for index, rule in enumerate(inputs[1].rules))
    rules = replace(inputs[1], rules=rows, bundle_hash=None)
    reference = write(tmp_path, (inputs[0], rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    assert loaded.rules.to_dict() == rules.to_dict()
    supported = [rule for rule in loaded.rules.rules if rule.status == 'supported']
    assert len(supported) > 1
    assert all(rule.parameters[0] is supported[0].parameters[0] for rule in supported)
    assert all(rule.contract_version is supported[0].contract_version for rule in supported)
    source_groups = {}
    for rule in loaded.rules.rules:
        assert rule.source_ids is source_groups.setdefault(rule.source_ids, rule.source_ids)


def test_shared_parameter_pairs_keep_scalar_types_and_signed_zero(tmp_path, inputs):
    values = (True, 1, 1.0, 0.0, -0.0)
    supported = [rule for rule in inputs[1].rules if rule.status == 'supported']
    assert len(supported) >= len(values)
    updates = {id(rule): value for rule, value in zip(supported, values)}
    rows = tuple(replace(rule, parameters=(('value', updates[id(rule)]),))
                 if id(rule) in updates else rule for rule in inputs[1].rules)
    rules = replace(inputs[1], rules=rows, bundle_hash=None)
    reference = write(tmp_path, (inputs[0], rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    actual = [dict(rule.parameters)['value'] for rule in loaded.rules.rules
              if rule.parameters and rule.parameters[0][0] == 'value']
    assert [type(value) for value in actual] == [type(value) for value in values]
    assert [value.hex() for value in actual if type(value) is float] == ['0x1.0000000000000p+0', '0x0.0p+0', '-0x0.0p+0']
    assert loaded.rules.bundle_hash == rules.bundle_hash


@pytest.mark.parametrize("operation", ["write", "copy"])
def test_repeat_write_and_copy_reject_tampered_existing_content(tmp_path, inputs, operation):
    reference = write(tmp_path / "source", inputs)
    source = load_minute_scope_input(tmp_path / "source", reference)
    write(tmp_path / "target", inputs)
    path = directory(tmp_path / "target", reference) / "rules.parquet"
    rewrite_table(path, lambda rows: rows[0].update({"instrument_id": "invalid.XSHE"}))
    with pytest.raises(MinuteRuleSnapshotError):
        if operation == "write":
            write(tmp_path / "target", inputs)
        else:
            copy_minute_scope_input(source, tmp_path / "target")


@pytest.mark.parametrize(("field", "value", "message"), [
    ("effective_from", "2021-02-30", "effective_from 必须是 ISO 日期"),
    ("effective_to", "", "effective_to"),
    ("available_at", "2021-01-01T00:00:00", "available_at 必须是带时区"),
    ("available_at", "2021-01-01T00:00:00.000+08:00", "规范秒精度"),
])
def test_rule_time_parsing_rejects_invalid_row_after_shared_values(tmp_path, inputs, field, value, message):
    reference = write(tmp_path, inputs)
    path = directory(tmp_path, reference) / "rules.parquet"
    rewrite_table(path, lambda rows: rows[-1].update({field: value}))
    refresh_file_digest(path)
    with pytest.raises(MinuteRuleSnapshotError, match=message):
        load_minute_scope_input(tmp_path, reference)


def test_rule_time_parsing_preserves_equal_instants_with_different_offsets(tmp_path, inputs):
    payload = inputs[1].to_dict()
    supported = [row for row in payload["rules"] if row["status"] == "supported"]
    supported[0]["available_at"] = "2020-01-01T08:00:00+08:00"
    supported[1]["available_at"] = "2020-01-01T00:00:00+00:00"
    rules = seal(payload, MinuteRuleSnapshotBundle)
    reference = write(tmp_path, (inputs[0], rules))
    loaded = load_minute_scope_input(tmp_path, reference)
    assert loaded.rules.to_dict() == rules.to_dict()
    actual = [row for row in loaded.rules.rules if row.status == "supported"]
    assert actual[0].available_at == actual[1].available_at
    assert actual[0].available_at.isoformat() != actual[1].available_at.isoformat()


def test_calendar_only_load_rejects_rewritten_policy_and_manifest(tmp_path, inputs):
    reference = write(tmp_path, inputs)
    assert load_minute_scope_calendar(tmp_path, reference) == inputs[0]
    path = directory(tmp_path, reference) / "policies.parquet"
    rewrite_table(path, lambda rows: rows[0].update({"previous_policy_hash": "0" * 64}))
    with pytest.raises(MinuteRuleSnapshotError, match="日历文件摘要不一致"):
        load_minute_scope_calendar(tmp_path, reference)
    refresh_file_digest(path)
    with pytest.raises(MinuteRuleSnapshotError, match="列式日历文件身份不一致"):
        load_minute_scope_calendar(tmp_path, reference)


@pytest.mark.parametrize("filename", ["policies.parquet", "instruments.parquet", "segments.parquet"])
def test_missing_frozen_calendar_file_is_rejected(tmp_path, inputs, filename):
    from research_pipeline.platform.immutable_files import unlink_readonly_file

    root = tmp_path / "package"
    reference = write(root, inputs)
    scope = load_minute_scope_input(root, reference)
    frozen, digest = freeze_minute_scope_input(scope, tmp_path / "plan", final_root=tmp_path / "plan")
    path = directory(frozen.root, reference) / filename
    unlink_readonly_file(path)
    with pytest.raises(MinuteRuleSnapshotError, match="缺文件"):
        load_minute_scope_calendar(frozen.root, reference)
    with pytest.raises(MinuteRuleSnapshotError, match="缺文件"):
        load_frozen_minute_scope(frozen.root, reference, manifest_digest=digest)


def test_frozen_plan_reuses_readonly_scope_members_and_survives_source_unlink(tmp_path, inputs):
    from research_pipeline.platform.immutable_files import freeze_file, unlink_readonly_file

    package_root = tmp_path / "package"
    plan_root = tmp_path / "plan"
    reference = write(package_root, inputs)
    source = load_minute_scope_input(package_root, reference)
    source_dir = directory(package_root, reference)
    plan_dir = directory(plan_root, reference)
    for name in source.files:
        freeze_file(source_dir / name)

    _, digest = freeze_minute_scope_input(source, plan_root, final_root=plan_root)

    for name in source.files:
        saved = plan_dir / name
        assert saved.samefile(source_dir / name)
        unlink_readonly_file(source_dir / name)
        assert saved.stat().st_mode & 0o222 == 0
    assert load_frozen_minute_scope(plan_root, reference, manifest_digest=digest).reference == reference
